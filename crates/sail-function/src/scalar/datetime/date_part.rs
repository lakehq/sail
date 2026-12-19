// SPDX-License-Identifier: Apache-2.0

use std::str::FromStr;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, Decimal128Builder, Float64Builder, Int32Builder,
    PrimitiveArray, new_empty_array, new_null_array,
};
use arrow::compute::kernels::cast_utils::IntervalUnit as DfIntervalPart;
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, DurationMicrosecondType, DurationMillisecondType,
    DurationNanosecondType, DurationSecondType, Field, FieldRef, IntervalDayTimeType,
    IntervalMonthDayNanoType, IntervalUnit, Time32MillisecondType, Time32SecondType,
    Time64MicrosecondType, Time64NanosecondType, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::{
    ColumnarValue, Documentation, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl,
    Signature,
};
use datafusion_functions::datetime::date_part::DatePartFunc;
use sail_common::datetime::calendar::{
    civil_from_days_wide, day_of_year, days_from_civil, iso_weekday_zero_monday,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::session::time_zone::session_spark_time_zone;

use crate::scalar::datetime::convert_tz::is_offset_stable_36h;
use crate::scalar::datetime::utils::exec::scalar_string_value;

const MAX_DEC18: i128 = 999_999_999_999_999_999;
const MAX_DEC21: i128 = 999_999_999_999_999_999_999;
// Safe microsecond bound strictly inside Chrono's `NaiveDateTime` range (`±260,000` years).
const CHRONO_SAFE_MICROS: i64 = 8_000_000_000_000_000_000;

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
}

fn normalize_part_token(raw: &str) -> String {
    let stripped = raw
        .strip_prefix(['\'', '"'])
        .and_then(|p| p.strip_suffix(['\'', '"']))
        .unwrap_or(raw);
    stripped.to_ascii_lowercase()
}

fn is_epoch_part(part: &str) -> bool {
    normalize_part_token(part) == "epoch"
}

fn is_second_part(part: &str) -> bool {
    let norm = normalize_part_token(part);
    matches!(norm.as_str(), "second" | "seconds" | "sec" | "secs" | "s")
        || DfIntervalPart::from_str(&norm).is_ok_and(|u| matches!(u, DfIntervalPart::Second))
}

fn is_year_part(part: &str) -> bool {
    matches!(
        normalize_part_token(part).as_str(),
        "year" | "years" | "y" | "yr" | "yrs"
    )
}

fn df_part_alias(part: &str) -> Option<&'static str> {
    match normalize_part_token(part).as_str() {
        "yearofweek" => Some("isoyear"),
        "dayofmonth" => Some("day"),
        "dayofyear" => Some("doy"),
        "dow_iso" | "dayofweek_iso" => Some("isodow"),
        "yr" | "yrs" => Some("year"),
        "mon" | "mons" => Some("month"),
        "qtr" => Some("quarter"),
        "w" => Some("week"),
        "d" => Some("day"),
        "h" | "hr" | "hrs" => Some("hour"),
        "m" | "min" | "mins" => Some("minute"),
        _ => None,
    }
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

fn unpack_if_encoded(array: &ArrayRef) -> Result<ArrayRef> {
    let leaf = unwrap_dictionary_and_ree(array.data_type()).clone();
    if &leaf != array.data_type() {
        Ok(arrow::compute::cast(array.as_ref(), &leaf)?)
    } else {
        Ok(Arc::clone(array))
    }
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
                let extract_ts = |ticks: i64| -> i128 {
                    let off_secs = spark_tz
                        .as_ref()
                        .map_or(0, |tz| tz.offset_secs_at_utc_ticks(ticks, *unit));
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
            DataType::Duration(TimeUnit::Second) => {
                let a = arr
                    .as_primitive_opt::<DurationSecondType>()
                    .ok_or_else(|| exec_datafusion_err!("expected Duration(Second)"))?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        builder.append_null();
                    } else {
                        builder.append_value(check_epoch(i128::from(a.value(i)) * 1_000_000)?);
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
                        builder.append_value(check_epoch(i128::from(a.value(i)) * 1_000)?);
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
                        builder.append_value(check_epoch(i128::from(a.value(i)))?);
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

    fn invoke_delegated(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some(part_arg) = args.args.first().cloned() else {
            return exec_err!("Spark `date_part` requires 2 arguments, got 0");
        };
        let Some(val_arg) = args.args.get(1).cloned() else {
            return exec_err!("Spark `date_part` requires 2 arguments, got 1");
        };

        let part_str_opt = match &part_arg {
            ColumnarValue::Scalar(sv) => scalar_string_value(sv)?.map(str::to_owned),
            ColumnarValue::Array(_) => None,
        };

        if let ColumnarValue::Scalar(ref sv) = part_arg
            && sv.is_null()
        {
            let ret_dt = args.return_field.data_type().clone();
            let is_scalar = matches!(val_arg, ColumnarValue::Scalar(_));
            return if is_scalar {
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

        if let Some(ref raw_part) = part_str_opt
            && let Some(alias) = df_part_alias(raw_part)
            && let Some(slot) = args.args.first_mut()
        {
            *slot = ColumnarValue::Scalar(ScalarValue::Utf8(Some(alias.to_string())));
        }

        let val_leaf_dt = unwrap_dictionary_and_ree(&val_arg.data_type()).clone();
        if let DataType::Timestamp(unit, Some(_)) = val_leaf_dt
            && !part_str_opt.as_deref().is_some_and(is_epoch_part)
        {
            let spark_tz = self.resolve_spark_tz(&args.config_options)?;
            let is_scalar = matches!(val_arg, ColumnarValue::Scalar(_));
            let rows = if is_scalar { 1 } else { args.number_rows };
            let raw_arr = unpack_if_encoded(&val_arg.to_array(rows)?)?;

            // If any value is outside Chrono's `NaiveDateTime` range (e.g. wide Date/Timestamp
            // years `> ±260,000`), evaluate via wide `sail_common::datetime::calendar`.
            if let Some(ref part_s) = part_str_opt
                && has_out_of_chrono_range_ticks(&raw_arr, unit, &spark_tz)
            {
                let out_arr = eval_wide_timestamp_part(
                    &raw_arr,
                    unit,
                    Some(&spark_tz),
                    part_s,
                    args.return_field.data_type(),
                )?;
                return if is_scalar {
                    Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                        out_arr.as_ref(),
                        0,
                    )?))
                } else {
                    Ok(ColumnarValue::Array(out_arr))
                };
            }

            let localized = localize_timestamp_array_to_ntz(&raw_arr, unit, &spark_tz)?;
            let localized_dt = localized.data_type().clone();
            if let Some(field_slot) = args.arg_fields.get_mut(1) {
                *field_slot = Arc::new(field_slot.as_ref().clone().with_data_type(localized_dt));
            }
            if let Some(arg_slot) = args.args.get_mut(1) {
                *arg_slot = if is_scalar {
                    ColumnarValue::Scalar(ScalarValue::try_from_array(localized.as_ref(), 0)?)
                } else {
                    ColumnarValue::Array(localized)
                };
            }
        } else if let DataType::Timestamp(unit, None) = val_leaf_dt
            && let Some(ref part_s) = part_str_opt
        {
            let is_scalar = matches!(val_arg, ColumnarValue::Scalar(_));
            let rows = if is_scalar { 1 } else { args.number_rows };
            let raw_arr = unpack_if_encoded(&val_arg.to_array(rows)?)?;
            if has_out_of_chrono_range_ticks(&raw_arr, unit, &SparkTimeZone::FixedOffset(0)) {
                let out_arr = eval_wide_timestamp_part(
                    &raw_arr,
                    unit,
                    None,
                    part_s,
                    args.return_field.data_type(),
                )?;
                return if is_scalar {
                    Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                        out_arr.as_ref(),
                        0,
                    )?))
                } else {
                    Ok(ColumnarValue::Array(out_arr))
                };
            }
        } else if matches!(val_leaf_dt, DataType::Date32)
            && let Some(ref part_s) = part_str_opt
        {
            let is_scalar = matches!(val_arg, ColumnarValue::Scalar(_));
            let rows = if is_scalar { 1 } else { args.number_rows };
            let raw_arr = unpack_if_encoded(&val_arg.to_array(rows)?)?;
            if has_out_of_chrono_range_date32(&raw_arr) {
                let out_arr =
                    eval_wide_date32_part(&raw_arr, part_s, args.return_field.data_type())?;
                return if is_scalar {
                    Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                        out_arr.as_ref(),
                        0,
                    )?))
                } else {
                    Ok(ColumnarValue::Array(out_arr))
                };
            }
        }

        self.inner.invoke_with_args(args)
    }
}

fn localize_timestamp_array_to_ntz(
    arr: &ArrayRef,
    unit: TimeUnit,
    spark_tz: &SparkTimeZone,
) -> Result<ArrayRef> {
    macro_rules! loc {
        ($ty:ty) => {{
            let a = arr
                .as_primitive_opt::<$ty>()
                .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
            let shifted = spark_tz
                .utc_to_local_ticks_array::<$ty>(a, false)
                .map_err(|e| exec_datafusion_err!("{e}"))?;
            Arc::new(shifted.with_timezone_opt(None::<Arc<str>>)) as ArrayRef
        }};
    }
    Ok(match unit {
        TimeUnit::Second => loc!(TimestampSecondType),
        TimeUnit::Millisecond => loc!(TimestampMillisecondType),
        TimeUnit::Microsecond => loc!(TimestampMicrosecondType),
        TimeUnit::Nanosecond => loc!(TimestampNanosecondType),
    })
}

fn has_out_of_chrono_range_ticks(arr: &ArrayRef, unit: TimeUnit, spark_tz: &SparkTimeZone) -> bool {
    let check_tick = |t: i64| -> bool {
        let off = i128::from(spark_tz.offset_secs_at_utc_ticks(t, unit));
        let local_us = match unit {
            TimeUnit::Second => (i128::from(t) + off) * 1_000_000,
            TimeUnit::Millisecond => (i128::from(t) + off * 1_000) * 1_000,
            TimeUnit::Microsecond => i128::from(t) + off * 1_000_000,
            TimeUnit::Nanosecond => (i128::from(t) + off * 1_000_000_000).div_euclid(1_000),
        };
        local_us.abs() > i128::from(CHRONO_SAFE_MICROS)
    };
    fn scan<T: ArrowPrimitiveType<Native = i64>>(arr: &ArrayRef, f: impl Fn(i64) -> bool) -> bool {
        arr.as_primitive_opt::<T>()
            .is_some_and(|a| (0..a.len()).any(|i| !a.is_null(i) && f(a.value(i))))
    }
    match unit {
        TimeUnit::Second => scan::<TimestampSecondType>(arr, check_tick),
        TimeUnit::Millisecond => scan::<TimestampMillisecondType>(arr, check_tick),
        TimeUnit::Microsecond => scan::<TimestampMicrosecondType>(arr, check_tick),
        TimeUnit::Nanosecond => scan::<TimestampNanosecondType>(arr, check_tick),
    }
}

fn has_out_of_chrono_range_date32(arr: &ArrayRef) -> bool {
    arr.as_primitive_opt::<Date32Type>().is_some_and(|a| {
        (0..a.len()).any(|i| !a.is_null(i) && a.value(i).unsigned_abs() > 90_000_000)
    })
}

/// Returns ISO-8601 `(iso_week_year, iso_week)` (`1..=53`) for proleptic Gregorian epoch `days`.
fn iso_week_of_year(days: i64) -> Option<(i64, u8)> {
    let dow_mon0 = i64::from(iso_weekday_zero_monday(days));
    let thursday_days = days.checked_add(3 - dow_mon0)?;
    let (iso_year, tm, td) = civil_from_days_wide(thursday_days)?;
    let doy_thursday = day_of_year(iso_year, tm, td)?;
    let iso_week = u8::try_from((doy_thursday - 1) / 7 + 1).ok()?;
    Some((iso_year, iso_week))
}

fn extract_wide_part_from_local_days_and_subday_us(
    local_days: i64,
    subday_us: i64,
    part: &str,
) -> Result<i64> {
    let norm = normalize_part_token(part);
    let (year, month, day) = civil_from_days_wide(local_days)
        .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] date out of range"))?;
    match norm.as_str() {
        "year" | "years" | "y" | "yr" | "yrs" => Ok(year),
        "yearofweek" | "isoyear" => {
            let (iso_y, _) = iso_week_of_year(local_days)
                .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] ISO year out of range"))?;
            Ok(iso_y)
        }
        "quarter" | "qtr" => Ok(i64::from((month - 1) / 3 + 1)),
        "month" | "mon" | "mons" | "months" => Ok(i64::from(month)),
        "week" | "w" | "weeks" => {
            let (_, iso_w) = iso_week_of_year(local_days)
                .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] ISO week out of range"))?;
            Ok(i64::from(iso_w))
        }
        "day" | "d" | "days" | "dayofmonth" => Ok(i64::from(day)),
        "doy" | "dayofyear" => {
            let doy = day_of_year(year, month, day).ok_or_else(|| {
                exec_datafusion_err!("[DATETIME_OVERFLOW] day of year out of range")
            })?;
            Ok(i64::from(doy))
        }
        // Matches DataFusion's `DatePartFunc`: `dow` = 0 (Sunday) .. 6 (Saturday); `isodow` = 1 (Monday) .. 7 (Sunday).
        "dow" | "dayofweek" => Ok((local_days + 4).rem_euclid(7)),
        "isodow" | "dow_iso" | "dayofweek_iso" => Ok((local_days + 3).rem_euclid(7) + 1),
        "hour" | "h" | "hours" | "hr" | "hrs" => Ok(subday_us.div_euclid(3_600_000_000)),
        "minute" | "m" | "min" | "mins" | "minutes" => {
            Ok((subday_us.div_euclid(60_000_000)).rem_euclid(60))
        }
        "second" | "seconds" | "sec" | "secs" | "s" => {
            Ok((subday_us.div_euclid(1_000_000)).rem_euclid(60))
        }
        other => exec_err!("Unsupported wide `date_part` field: '{other}'"),
    }
}

fn finish_wide_part_array(values: Vec<Option<i64>>, ret_dt: &DataType) -> Result<ArrayRef> {
    match ret_dt {
        DataType::Int32 => {
            let mut b = Int32Builder::with_capacity(values.len());
            for v in values {
                match v {
                    None => b.append_null(),
                    Some(n) => {
                        let i = i32::try_from(n).map_err(|_| {
                            exec_datafusion_err!(
                                "[DATETIME_OVERFLOW] date_part value {n} overflows Int32"
                            )
                        })?;
                        b.append_value(i);
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Float64 => {
            let mut b = Float64Builder::with_capacity(values.len());
            for v in values {
                b.append_option(v.map(|n| n as f64));
            }
            Ok(Arc::new(b.finish()))
        }
        other => exec_err!("Unexpected wide `date_part` return type: {other}"),
    }
}

fn eval_wide_timestamp_part(
    arr: &ArrayRef,
    unit: TimeUnit,
    spark_tz: Option<&SparkTimeZone>,
    part: &str,
    ret_dt: &DataType,
) -> Result<ArrayRef> {
    let extract_one = |ticks: i64| -> Result<i64> {
        let off = spark_tz.map_or(0_i128, |tz| {
            i128::from(tz.offset_secs_at_utc_ticks(ticks, unit))
        });
        let (local_days_i128, subday_us_i128) = match unit {
            TimeUnit::Second => {
                let ls = i128::from(ticks) + off;
                (ls.div_euclid(86_400), ls.rem_euclid(86_400) * 1_000_000)
            }
            TimeUnit::Millisecond => {
                let lms = i128::from(ticks) + off * 1_000;
                (
                    lms.div_euclid(86_400_000),
                    lms.rem_euclid(86_400_000) * 1_000,
                )
            }
            TimeUnit::Microsecond => {
                let lus = i128::from(ticks) + off * 1_000_000;
                (
                    lus.div_euclid(86_400_000_000),
                    lus.rem_euclid(86_400_000_000),
                )
            }
            TimeUnit::Nanosecond => {
                let lns = i128::from(ticks) + off * 1_000_000_000;
                (
                    lns.div_euclid(86_400_000_000_000),
                    (lns.rem_euclid(86_400_000_000_000)).div_euclid(1_000),
                )
            }
        };
        let local_days = i64::try_from(local_days_i128)
            .map_err(|_| exec_datafusion_err!("[DATETIME_OVERFLOW] timestamp day out of range"))?;
        extract_wide_part_from_local_days_and_subday_us(local_days, subday_us_i128 as i64, part)
    };

    macro_rules! run_ts {
        ($ty:ty) => {{
            let a: &PrimitiveArray<$ty> = arr
                .as_primitive_opt()
                .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
            let mut vals = Vec::with_capacity(a.len());
            for i in 0..a.len() {
                if a.is_null(i) {
                    vals.push(None);
                } else {
                    vals.push(Some(extract_one(a.value(i))?));
                }
            }
            finish_wide_part_array(vals, ret_dt)
        }};
    }
    match unit {
        TimeUnit::Second => run_ts!(TimestampSecondType),
        TimeUnit::Millisecond => run_ts!(TimestampMillisecondType),
        TimeUnit::Microsecond => run_ts!(TimestampMicrosecondType),
        TimeUnit::Nanosecond => run_ts!(TimestampNanosecondType),
    }
}

fn eval_wide_date32_part(arr: &ArrayRef, part: &str, ret_dt: &DataType) -> Result<ArrayRef> {
    let a = arr
        .as_primitive_opt::<Date32Type>()
        .ok_or_else(|| exec_datafusion_err!("expected Date32 array"))?;
    let mut vals = Vec::with_capacity(a.len());
    for i in 0..a.len() {
        if a.is_null(i) {
            vals.push(None);
        } else {
            vals.push(Some(extract_wide_part_from_local_days_and_subday_us(
                i64::from(a.value(i)),
                0,
                part,
            )?));
        }
    }
    finish_wide_part_array(vals, ret_dt)
}

impl ScalarUDFImpl for DatePart {
    fn name(&self) -> &str {
        "date_part"
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [field_opt, temporal_opt] = take_function_args(self.name(), args.scalar_arguments)?;
        let [part_field, temporal_field] = take_function_args(self.name(), args.arg_fields)?;
        let temporal_nullable = temporal_field.is_nullable()
            || unpacked_values_nullable(temporal_field.data_type())
            || part_field.is_nullable()
            || unpacked_values_nullable(part_field.data_type());

        if let Some(sv) = *field_opt {
            if sv.is_null() {
                return Ok(Arc::new(Field::new(self.name(), DataType::Float64, true)));
            }
            if let Ok(Some(part)) = scalar_string_value(sv) {
                if !self.integer_seconds && is_epoch_part(part) {
                    let (p, s) = epoch_decimal_type(temporal_field.data_type());
                    return Ok(Arc::new(Field::new(
                        self.name(),
                        DataType::Decimal128(p, s),
                        temporal_nullable,
                    )));
                }
                if !self.integer_seconds && is_second_part(part) {
                    let (p, s) = seconds_decimal_type(temporal_field.data_type());
                    return Ok(Arc::new(Field::new(
                        self.name(),
                        DataType::Decimal128(p, s),
                        temporal_nullable,
                    )));
                }
                if let Some(alias) = df_part_alias(part) {
                    let aliased_sv = ScalarValue::Utf8(Some(alias.to_string()));
                    let scalar_args = [Some(&aliased_sv), *temporal_opt];
                    let field = self.inner.return_field_from_args(ReturnFieldArgs {
                        arg_fields: args.arg_fields,
                        scalar_arguments: &scalar_args,
                    })?;
                    return Ok(Arc::new(
                        field.as_ref().clone().with_nullable(temporal_nullable),
                    ));
                }
            }
        }

        let field = self.inner.return_field_from_args(args)?;
        Ok(Arc::new(
            field.as_ref().clone().with_nullable(temporal_nullable),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some(first) = args.args.first() else {
            return exec_err!("Spark `date_part` requires 2 arguments, got 0");
        };
        let Some(second) = args.args.get(1) else {
            return exec_err!("Spark `date_part` requires 2 arguments, got 1");
        };
        if !self.integer_seconds
            && let ColumnarValue::Scalar(sv) = first
            && let Ok(Some(part)) = scalar_string_value(sv)
        {
            if is_epoch_part(part) {
                let (p, s) = epoch_decimal_type(&second.data_type());
                return self.invoke_epoch(second, p, s, &args.config_options, args.number_rows);
            }
            if is_second_part(part) {
                let (p, s) = seconds_decimal_type(&second.data_type());
                return self.invoke_decimal_seconds(
                    second,
                    p,
                    s,
                    &args.config_options,
                    args.number_rows,
                );
            }
        }
        self.invoke_delegated(args)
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
        if !is_year_part(part_str) {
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
