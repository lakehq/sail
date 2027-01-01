// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::fmt::Debug;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, new_null_array};
use datafusion::arrow::compute::CastOptions;
use datafusion::arrow::datatypes::{
    ArrowTimestampType, DataType, Field, FieldRef, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::arrow::array::PrimitiveArray;
use datafusion_common::format::DEFAULT_FORMAT_OPTIONS;
use datafusion_common::{
    DataFusionError, Result, ScalarValue, exec_datafusion_err, exec_err, internal_err,
};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::parse::{
    TimestampParseCache, TimestampParseError, TimestampParseOptions, parse_iso_timestamp_ticks,
    parse_iso_timestamp_ticks_with_cache,
};
use sail_common::datetime::system_now_utc_micros;
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::array::container_walk::cast_with_options_euclid;
use sail_common_datafusion::array::encoding::unpack_encoded_columnar;
use sail_common_datafusion::data_type::{logical_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::utils::datetime::{SparkZone, localize_with_fallback};
use sail_common_datafusion::utils::items::ItemTaker;

use crate::scalar::datetime::utils::common::string_array_iter;
use crate::scalar::datetime::utils::format::DateTimeFormat;
use crate::scalar::datetime::utils::parser::parse_timestamp_string;

mod numeric;

/// Truncates a DateTime's nanoseconds to microseconds.
/// This preserves fractional seconds when converting from nanosecond precision to microsecond precision.
fn truncate_datetime_to_microseconds(datetime: &chrono::DateTime<chrono::Utc>) -> i64 {
    use chrono::Timelike;

    let timestamp_secs = datetime.timestamp();
    let nanos = datetime.nanosecond();

    // Convert nanoseconds to microseconds by truncation
    // 1 microsecond = 1000 nanoseconds
    let micros_from_nanos = nanos as i64 / 1000;

    // Combine seconds and microseconds
    timestamp_secs * 1_000_000 + micros_from_nanos
}

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};

#[derive(Debug, PartialEq, Eq, Hash)]
pub enum TimestampParser {
    Ltz { default_timezone: String },
    Ntz,
}

fn days_in_month(year: i64, month: u32) -> Option<u32> {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => Some(31),
        4 | 6 | 9 | 11 => Some(30),
        2 if year.rem_euclid(4) == 0
            && (year.rem_euclid(100) != 0 || year.rem_euclid(400) == 0) =>
        {
            Some(29)
        }
        2 => Some(28),
        _ => None,
    }
}

fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = year - i64::from(month <= 2);
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let shifted_month = i64::from(month) + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * shifted_month + 2) / 5 + i64::from(day) - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

fn local_timestamp_micros(
    year: i64,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
    micros: u32,
) -> Option<i128> {
    if day == 0
        || day > days_in_month(year, month)?
        || hour >= 24
        || minute >= 60
        || second >= 60
        || micros >= 1_000_000
    {
        return None;
    }
    Some(
        i128::from(days_from_civil(year, month, day)) * 86_400_000_000
            + i128::from(hour) * 3_600_000_000
            + i128::from(minute) * 60_000_000
            + i128::from(second) * 1_000_000
            + i128::from(micros),
    )
}

enum FixedDateTimePattern {
    /// `yyyy/MM/dd HH:mm:ss` or `yyyy-MM-dd HH:mm:ss`
    YmdHms { date_sep: u8 },
}

impl FixedDateTimePattern {
    fn from_format(format: &str) -> Option<Self> {
        match format {
            "yyyy/MM/dd HH:mm:ss" => Some(Self::YmdHms { date_sep: b'/' }),
            "yyyy-MM-dd HH:mm:ss" => Some(Self::YmdHms { date_sep: b'-' }),
            _ => None,
        }
    }

    #[inline]
    fn parse_local_micros(&self, value: &str) -> Option<i64> {
        let bytes = value.as_bytes();
        match *self {
            Self::YmdHms { date_sep } => {
                if bytes.len() != 19
                    || bytes[4] != date_sep
                    || bytes[7] != date_sep
                    || bytes[10] != b' '
                    || bytes[13] != b':'
                    || bytes[16] != b':'
                {
                    return None;
                }
                let year = parse_4_digits(&bytes[0..4])? as i64;
                let month = parse_2_digits(&bytes[5..7])?;
                let day = parse_2_digits(&bytes[8..10])?;
                let hour = parse_2_digits(&bytes[11..13])?;
                let minute = parse_2_digits(&bytes[14..16])?;
                let second = parse_2_digits(&bytes[17..19])?;
                let micros = local_timestamp_micros(year, month, day, hour, minute, second, 0)?;
                i64::try_from(micros).ok()
            }
        }
    }
}

#[inline]
fn parse_2_digits(b: &[u8]) -> Option<u32> {
    let d0 = b[0].wrapping_sub(b'0');
    let d1 = b[1].wrapping_sub(b'0');
    if d0 <= 9 && d1 <= 9 {
        Some(u32::from(d0) * 10 + u32::from(d1))
    } else {
        None
    }
}

#[inline]
fn parse_4_digits(b: &[u8]) -> Option<u32> {
    let hi = parse_2_digits(&b[0..2])?;
    let lo = parse_2_digits(&b[2..4])?;
    Some(hi * 100 + lo)
}

enum ScalarFormat {
    Omitted,
    Null,
    Format(DateTimeFormat, Option<FixedDateTimePattern>),
}

impl TimestampParser {
    pub fn has_explicit_timezone(value: &str) -> bool {
        parse_timestamp_string(value).is_some_and(|parsed| parsed.timezone.is_some())
    }

    fn formatted_string_to_microseconds_with_zone(
        &self,
        value: &str,
        format: &DateTimeFormat,
        default_zone: Option<&SparkZone>,
        is_try: bool,
    ) -> Result<Option<i64>> {
        let parsed = match format.parse_datetime_value(value) {
            Ok(v) => v,
            Err(_e) if is_try => return Ok(None),
            Err(e) => return Err(e),
        };
        match self {
            TimestampParser::Ltz { default_timezone } => {
                let datetime = if let Some(offset) = parsed.offset {
                    parsed
                        .datetime
                        .and_local_timezone(offset)
                        .single()
                        .map(|x| x.to_utc())
                        .ok_or_else(|| exec_datafusion_err!("cannot apply parsed offset"))?
                } else {
                    let owned_zone;
                    let timezone = if let Some(tz_name) = parsed.timezone.as_deref() {
                        owned_zone = match SparkZone::parse(tz_name) {
                            Ok(v) => v,
                            Err(_e) if is_try => return Ok(None),
                            Err(e) => return Err(e),
                        };
                        &owned_zone
                    } else if let Some(zone) = default_zone {
                        zone
                    } else {
                        owned_zone = match SparkZone::parse(default_timezone) {
                            Ok(v) => v,
                            Err(_e) if is_try => return Ok(None),
                            Err(e) => return Err(e),
                        };
                        &owned_zone
                    };
                    let localized = match timezone {
                        SparkZone::Fixed(zone) => localize_with_fallback(zone, &parsed.datetime),
                        SparkZone::Named(zone) => localize_with_fallback(zone, &parsed.datetime),
                    };
                    match localized {
                        Ok(v) => v,
                        Err(_e) if is_try => return Ok(None),
                        Err(e) => return Err(e),
                    }
                };
                // Truncate nanoseconds to microseconds to preserve fractional seconds
                let micros = truncate_datetime_to_microseconds(&datetime);
                Ok(Some(micros))
            }
            TimestampParser::Ntz => Ok(Some(parsed.datetime.and_utc().timestamp_micros())),
        }
    }

    fn formatted_string_to_microseconds(
        &self,
        value: &str,
        format: &DateTimeFormat,
        is_try: bool,
    ) -> Result<Option<i64>> {
        self.formatted_string_to_microseconds_with_zone(value, format, None, is_try)
    }

    #[cfg(test)]
    fn string_to_microseconds(&self, value: &str, safe: bool) -> Result<Option<i64>> {
        match self.parse_unformatted(value) {
            Ok(value) => Ok(Some(value)),
            Err(_error) if safe => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub fn parse_unformatted(&self, value: &str) -> Result<i64> {
        let (is_ltz, default_tz) = self.resolve_spark_tz()?;
        let now_utc_micros = system_now_utc_micros();
        let opts = TimestampParseOptions {
            allow_tz_for_ntz: true,
            allow_just_time: true,
            just_time_date_days: None,
            now_utc_micros: Some(now_utc_micros),
        };
        parse_iso_timestamp_ticks(value, TimeUnit::Microsecond, is_ltz, &default_tz, opts)
            .map_err(|err| map_iso_parse_error(value, TimeUnit::Microsecond, err))
    }

    fn resolve_spark_tz(&self) -> Result<(bool, SparkTimeZone)> {
        match self {
            TimestampParser::Ltz { default_timezone } => {
                let tz = SparkTimeZone::parse(default_timezone.trim())
                    .map_err(|_| exec_datafusion_err!("invalid time zone: {default_timezone}"))?;
                Ok((true, tz))
            }
            TimestampParser::Ntz => Ok((false, SparkTimeZone::UTC)),
        }
    }
}

fn map_iso_parse_error(value: &str, unit: TimeUnit, err: TimestampParseError) -> DataFusionError {
    match err {
        TimestampParseError::InvalidSyntax => exec_datafusion_err!("invalid timestamp: {value}"),
        TimestampParseError::InvalidTimeZone(tz) => {
            exec_datafusion_err!("invalid time zone: {tz}")
        }
        TimestampParseError::Overflow => {
            exec_datafusion_err!("timestamp is outside the {unit:?} range")
        }
    }
}

fn timestamp_scalar(value: Option<i64>, unit: TimeUnit, timezone: Option<Arc<str>>) -> ScalarValue {
    match unit {
        TimeUnit::Second => ScalarValue::TimestampSecond(value, timezone),
        TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(value, timezone),
        TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(value, timezone),
        TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(value, timezone),
    }
}

fn parse_unformatted_array_typed<T: ArrowTimestampType>(
    array: &ArrayRef,
    is_ltz: bool,
    default_tz: &SparkTimeZone,
    opts: TimestampParseOptions,
    safe: bool,
    timezone: Option<Arc<str>>,
) -> Result<ArrayRef> {
    let mut cache = TimestampParseCache::default();
    let parsed: PrimitiveArray<T> = string_array_iter(array.as_ref())?
        .map(|value| match value {
            None => Ok(None),
            Some(s) => {
                match parse_iso_timestamp_ticks_with_cache(
                    s,
                    T::UNIT,
                    is_ltz,
                    default_tz,
                    opts,
                    &mut cache,
                ) {
                    Ok(ticks) => Ok(Some(ticks)),
                    Err(_) if safe => Ok(None),
                    Err(err) => Err(map_iso_parse_error(s, T::UNIT, err)),
                }
            }
        })
        .collect::<Result<_>>()?;
    Ok(Arc::new(parsed.with_timezone_opt(timezone)))
}

fn cast_micros_columnar_to_unit(
    value: ColumnarValue,
    target_unit: TimeUnit,
    timezone: Option<Arc<str>>,
    safe: bool,
) -> Result<ColumnarValue> {
    if target_unit == TimeUnit::Microsecond {
        return Ok(value);
    }
    let target_type = DataType::Timestamp(target_unit, timezone);
    let cast_options = CastOptions {
        safe,
        format_options: DEFAULT_FORMAT_OPTIONS,
    };
    match value {
        ColumnarValue::Array(array) => {
            cast_with_options_euclid(&array, &target_type, &cast_options).map(ColumnarValue::Array)
        }
        ColumnarValue::Scalar(scalar) => {
            let arr = scalar.to_array()?;
            let converted = cast_with_options_euclid(&arr, &target_type, &cast_options)?;
            ScalarValue::try_from_array(&converted, 0).map(ColumnarValue::Scalar)
        }
    }
}

/// Spark-compatible `to_timestamp` / `try_to_timestamp` (and their `_ntz`
/// counterparts / `CAST(str AS TIMESTAMP[_NTZ])`).
///
/// Honors `spark.sql.ansi.enabled` via two flags (same shape as the ANSI-aware
/// date/make_interval UDFs):
/// - `is_try` selects the safe variant (`try_to_timestamp`) and drives `name()`.
/// - `ansi_mode` is the session flag captured at planning.
///
/// A parse/cast failure returns NULL when `is_try || !ansi_mode` and errors
/// otherwise. The `timezone` field selects LTZ (Some, applies the input's
/// timezone or the session default) vs NTZ (None, keeps wall clock).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Timestamp {
    timezone: Option<Arc<str>>,
    time_unit: TimeUnit,
    parser: TimestampParser,
    signature: Signature,
    ansi_mode: bool,
    is_try: bool,
}

impl Timestamp {
    pub fn try_new(timezone: Option<Arc<str>>, ansi_mode: bool, is_try: bool) -> Result<Self> {
        let parser = if let Some(ref timezone) = timezone {
            TimestampParser::Ltz {
                default_timezone: timezone.as_ref().to_string(),
            }
        } else {
            TimestampParser::Ntz
        };
        Ok(Self {
            timezone: timezone.map(|zone| {
                Arc::from(
                    sail_common_datafusion::utils::datetime::arrow_timezone_label(&zone).as_ref(),
                )
            }),
            time_unit: TimeUnit::Microsecond,
            parser,
            // Time-only inputs depend on the current date, but remain stable within a query.
            signature: Signature::variadic_any(Volatility::Stable),
            ansi_mode,
            is_try,
        })
    }

    pub fn with_time_unit(mut self, time_unit: TimeUnit) -> Self {
        self.time_unit = time_unit;
        self
    }

    pub fn time_unit(&self) -> TimeUnit {
        self.time_unit
    }

    pub fn timezone(&self) -> Option<&str> {
        match &self.parser {
            TimestampParser::Ntz => None,
            TimestampParser::Ltz { default_timezone } => Some(default_timezone),
        }
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    fn timestamp_type(&self) -> DataType {
        DataType::Timestamp(self.time_unit, self.timezone.clone())
    }

    /// Whether a parse/cast failure yields NULL: `try_*` always, or the strict
    /// variant when ANSI is disabled.
    fn safe(&self) -> bool {
        self.is_try || !self.ansi_mode
    }
}

impl ScalarUDFImpl for Timestamp {
    fn name(&self) -> &str {
        match (&self.parser, self.is_try) {
            (TimestampParser::Ltz { .. }, false) => "to_timestamp",
            (TimestampParser::Ltz { .. }, true) => "try_to_timestamp",
            (TimestampParser::Ntz, false) => "to_timestamp_ntz",
            (TimestampParser::Ntz, true) => "try_to_timestamp_ntz",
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
        let nullable = if self.is_try {
            true
        } else {
            match args.arg_fields {
                [field] if unwrap_dictionary_and_ree(field.data_type()).is_numeric() => {
                    let leaf = unwrap_dictionary_and_ree(field.data_type());
                    field.is_nullable()
                        || logical_values_nullable(field.data_type())
                        || leaf.is_floating()
                }
                _ => true,
            }
        };
        Ok(Arc::new(Field::new(
            self.name(),
            self.timestamp_type(),
            nullable,
        )))
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let Some(first) = arg_types.first() else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 2),
                arg_types.len(),
            ));
        };
        if !matches!(arg_types.len(), 1 | 2) {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 2),
                arg_types.len(),
            ));
        }
        match unwrap_dictionary_and_ree(first) {
            dt if dt.is_numeric() && arg_types.len() == 1 && self.timezone.is_some() => {}
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {}
            other => {
                return Err(unsupported_data_type_exec_err(
                    self.name(),
                    "STRING or NULL",
                    other,
                ));
            }
        }
        let mut coerced = arg_types.to_vec();
        if let Some(format) = arg_types.get(1) {
            match unwrap_dictionary_and_ree(format) {
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {}
                // A NULL format yields a NULL result; coerce it to a Utf8 null.
                DataType::Null => {
                    if let Some(slot) = coerced.get_mut(1) {
                        *slot = DataType::Utf8;
                    }
                }
                other => {
                    return Err(unsupported_data_type_exec_err(self.name(), "STRING", other));
                }
            }
        }
        Ok(coerced)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { args, .. } = args;
        let (arg, format) = match args.len() {
            1 => (args.one()?, None),
            2 => {
                let (arg, format) = args.two()?;
                (arg, Some(format))
            }
            _ => return exec_err!("spark_timestamp requires 1 or 2 arguments"),
        };
        let arg = unpack_encoded_columnar(arg)?;
        let format = format.map(unpack_encoded_columnar).transpose()?;
        if format.is_none()
            && arg.data_type().is_numeric()
            && let Some(zone) = &self.timezone
        {
            let safe = self.safe();
            let result = match arg {
                ColumnarValue::Array(array) => {
                    numeric::timestamp_from_seconds(&array, zone, safe).map(ColumnarValue::Array)?
                }
                ColumnarValue::Scalar(scalar) => {
                    let result = numeric::timestamp_from_seconds(&scalar.to_array()?, zone, safe)?;
                    ScalarValue::try_from_array(&result, 0).map(ColumnarValue::Scalar)?
                }
            };
            return cast_micros_columnar_to_unit(
                result,
                self.time_unit,
                self.timezone.clone(),
                safe,
            );
        }
        let safe = self.safe();
        match (arg, format) {
            (ColumnarValue::Array(array), Some(ColumnarValue::Array(format_array))) => {
                let result = self.parse_array_with_format_array(&array, &format_array, safe)?;
                cast_micros_columnar_to_unit(result, self.time_unit, self.timezone.clone(), safe)
            }
            (ColumnarValue::Scalar(scalar), Some(ColumnarValue::Array(format_array))) => {
                let (array, format_array) = ColumnarValue::values_to_arrays(&[
                    ColumnarValue::Scalar(scalar),
                    ColumnarValue::Array(format_array),
                ])?
                .two()?;
                let result = self.parse_array_with_format_array(&array, &format_array, safe)?;
                cast_micros_columnar_to_unit(result, self.time_unit, self.timezone.clone(), safe)
            }
            (ColumnarValue::Array(array), format) => {
                let format = parse_scalar_format(format)?;
                match format {
                    ScalarFormat::Null => Ok(ColumnarValue::Array(new_null_array(
                        &self.timestamp_type(),
                        array.len(),
                    ))),
                    ScalarFormat::Omitted => {
                        let (is_ltz, default_tz) = match self.parser.resolve_spark_tz() {
                            Ok(resolved) => resolved,
                            Err(_) if safe => {
                                return Ok(ColumnarValue::Array(new_null_array(
                                    &self.timestamp_type(),
                                    array.len(),
                                )));
                            }
                            Err(err) => return Err(err),
                        };
                        let now_utc_micros = system_now_utc_micros();
                        let opts = TimestampParseOptions {
                            allow_tz_for_ntz: true,
                            allow_just_time: true,
                            just_time_date_days: is_ltz
                                .then(|| default_tz.current_date_days(now_utc_micros))
                                .flatten(),
                            now_utc_micros: Some(now_utc_micros),
                        };
                        let out = match self.time_unit {
                            TimeUnit::Second => {
                                parse_unformatted_array_typed::<TimestampSecondType>(
                                    &array,
                                    is_ltz,
                                    &default_tz,
                                    opts,
                                    safe,
                                    self.timezone.clone(),
                                )?
                            }
                            TimeUnit::Millisecond => {
                                parse_unformatted_array_typed::<TimestampMillisecondType>(
                                    &array,
                                    is_ltz,
                                    &default_tz,
                                    opts,
                                    safe,
                                    self.timezone.clone(),
                                )?
                            }
                            TimeUnit::Microsecond => {
                                parse_unformatted_array_typed::<TimestampMicrosecondType>(
                                    &array,
                                    is_ltz,
                                    &default_tz,
                                    opts,
                                    safe,
                                    self.timezone.clone(),
                                )?
                            }
                            TimeUnit::Nanosecond => {
                                parse_unformatted_array_typed::<TimestampNanosecondType>(
                                    &array,
                                    is_ltz,
                                    &default_tz,
                                    opts,
                                    safe,
                                    self.timezone.clone(),
                                )?
                            }
                        };
                        Ok(ColumnarValue::Array(out))
                    }
                    ScalarFormat::Format(format, fast) => {
                        let default_zone = match &self.parser {
                            TimestampParser::Ltz { default_timezone } => {
                                SparkZone::parse(default_timezone).ok()
                            }
                            TimestampParser::Ntz => None,
                        };
                        let fixed_offset_micros = match (&self.parser, &default_zone) {
                            (TimestampParser::Ntz, _) => Some(0i64),
                            (TimestampParser::Ltz { .. }, Some(SparkZone::Fixed(offset))) => {
                                Some(i64::from(offset.local_minus_utc()) * 1_000_000)
                            }
                            (
                                TimestampParser::Ltz { default_timezone },
                                Some(SparkZone::Named(_)),
                            ) if matches!(
                                default_timezone.as_str(),
                                "UTC" | "Etc/UTC" | "GMT" | "Etc/GMT" | "Z"
                            ) =>
                            {
                                Some(0i64)
                            }
                            _ => None,
                        };
                        let array: PrimitiveArray<TimestampMicrosecondType> =
                            string_array_iter(array.as_ref())?
                                .map(|value| {
                                    value
                                        .map(|value| {
                                            if let Some(ref fast) = fast
                                                && let Some(fixed_offset) = fixed_offset_micros
                                                && let Some(local_micros) =
                                                    fast.parse_local_micros(value)
                                                && let Some(utc_micros) =
                                                    local_micros.checked_sub(fixed_offset)
                                            {
                                                return Ok(Some(utc_micros));
                                            }
                                            self.parser.formatted_string_to_microseconds_with_zone(
                                                value,
                                                &format,
                                                default_zone.as_ref(),
                                                safe,
                                            )
                                        })
                                        .transpose()
                                        .map(Option::flatten)
                                })
                                .collect::<Result<_>>()?;
                        let array = array.with_timezone_opt(self.timezone.clone());
                        cast_micros_columnar_to_unit(
                            ColumnarValue::Array(Arc::new(array)),
                            self.time_unit,
                            self.timezone.clone(),
                            safe,
                        )
                    }
                }
            }
            (ColumnarValue::Scalar(scalar), format) => {
                let format = parse_scalar_format(format)?;
                if matches!(format, ScalarFormat::Null) || scalar.is_null() {
                    return Ok(ColumnarValue::Scalar(timestamp_scalar(
                        None,
                        self.time_unit,
                        self.timezone.clone(),
                    )));
                }

                let Some(Some(v)) = scalar.try_as_str() else {
                    return exec_err!("expected string scalar for `timestamp`");
                };
                match &format {
                    ScalarFormat::Omitted => {
                        let (is_ltz, default_tz) = match self.parser.resolve_spark_tz() {
                            Ok(resolved) => resolved,
                            Err(_) if safe => {
                                return Ok(ColumnarValue::Scalar(timestamp_scalar(
                                    None,
                                    self.time_unit,
                                    self.timezone.clone(),
                                )));
                            }
                            Err(err) => return Err(err),
                        };
                        let now_utc_micros = system_now_utc_micros();
                        let opts = TimestampParseOptions {
                            allow_tz_for_ntz: true,
                            allow_just_time: true,
                            just_time_date_days: is_ltz
                                .then(|| default_tz.current_date_days(now_utc_micros))
                                .flatten(),
                            now_utc_micros: Some(now_utc_micros),
                        };
                        let value = match parse_iso_timestamp_ticks(
                            v,
                            self.time_unit,
                            is_ltz,
                            &default_tz,
                            opts,
                        ) {
                            Ok(ticks) => Some(ticks),
                            Err(_) if safe => None,
                            Err(err) => return Err(map_iso_parse_error(v, self.time_unit, err)),
                        };
                        Ok(ColumnarValue::Scalar(timestamp_scalar(
                            value,
                            self.time_unit,
                            self.timezone.clone(),
                        )))
                    }
                    ScalarFormat::Format(format, _) => {
                        let value = self
                            .parser
                            .formatted_string_to_microseconds(v, format, safe)?;
                        cast_micros_columnar_to_unit(
                            ColumnarValue::Scalar(ScalarValue::TimestampMicrosecond(
                                value,
                                self.timezone.clone(),
                            )),
                            self.time_unit,
                            self.timezone.clone(),
                            safe,
                        )
                    }
                    ScalarFormat::Null => Ok(ColumnarValue::Scalar(timestamp_scalar(
                        None,
                        self.time_unit,
                        self.timezone.clone(),
                    ))),
                }
            }
        }
    }
}

fn parse_scalar_format(format: Option<ColumnarValue>) -> Result<ScalarFormat> {
    match format {
        Some(ColumnarValue::Scalar(scalar)) => match scalar.try_as_str() {
            Some(Some(format)) => Ok(ScalarFormat::Format(
                DateTimeFormat::for_parsing(format)?,
                FixedDateTimePattern::from_format(format),
            )),
            Some(None) => Ok(ScalarFormat::Null),
            None => exec_err!("spark_timestamp format argument must be a string scalar"),
        },
        Some(ColumnarValue::Array(_)) => {
            internal_err!("expected scalar format argument for `spark_timestamp`")
        }
        None => Ok(ScalarFormat::Omitted),
    }
}

impl Timestamp {
    fn parse_array_with_format_array(
        &self,
        array: &Arc<dyn datafusion::arrow::array::Array>,
        format_array: &Arc<dyn datafusion::arrow::array::Array>,
        safe: bool,
    ) -> Result<ColumnarValue> {
        if array.len() != format_array.len() {
            return exec_err!("spark_timestamp value and format arrays must have the same length");
        }
        let mut cache = HashMap::<String, DateTimeFormat>::new();
        let formats = string_array_iter(format_array.as_ref())?;
        let array = self.parse_array_with_formats(array, formats, &mut cache, safe)?;
        Ok(ColumnarValue::Array(Arc::new(
            array.with_timezone_opt(self.timezone.clone()),
        )))
    }

    fn parse_array_with_formats<'f>(
        &self,
        array: &Arc<dyn datafusion::arrow::array::Array>,
        formats: impl Iterator<Item = Option<&'f str>>,
        cache: &mut HashMap<String, DateTimeFormat>,
        safe: bool,
    ) -> Result<PrimitiveArray<TimestampMicrosecondType>> {
        self.parse_values_with_formats(string_array_iter(array.as_ref())?, formats, cache, safe)
    }

    fn parse_values_with_formats<'v, 'f>(
        &self,
        values: impl Iterator<Item = Option<&'v str>>,
        formats: impl Iterator<Item = Option<&'f str>>,
        cache: &mut HashMap<String, DateTimeFormat>,
        safe: bool,
    ) -> Result<PrimitiveArray<TimestampMicrosecondType>> {
        values
            .zip(formats)
            .map(|(value, format)| match (value, format) {
                (Some(value), Some(format)) => {
                    let format = get_or_parse_format(cache, format)?;
                    self.parser
                        .formatted_string_to_microseconds(value, format, safe)
                }
                _ => Ok(None),
            })
            .collect::<Result<_>>()
    }
}

fn get_or_parse_format<'a>(
    cache: &'a mut HashMap<String, DateTimeFormat>,
    pattern: &str,
) -> Result<&'a DateTimeFormat> {
    match cache.entry(pattern.to_string()) {
        Entry::Occupied(entry) => Ok(entry.into_mut()),
        Entry::Vacant(entry) => Ok(entry.insert(DateTimeFormat::for_parsing(pattern)?)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unformatted_parser_rejects_leap_seconds_in_safe_and_strict_modes() -> Result<()> {
        let parser = TimestampParser::Ltz {
            default_timezone: "UTC".to_string(),
        };

        assert_eq!(
            parser.string_to_microseconds("2026-06-15 23:59:60", true)?,
            None
        );
        assert!(
            parser
                .string_to_microseconds("2026-06-15 23:59:60", false)
                .is_err()
        );
        Ok(())
    }

    #[test]
    fn unformatted_parser_matches_spark_range_and_zone_forms() -> Result<()> {
        let parser = TimestampParser::Ltz {
            default_timezone: "UTC".to_string(),
        };

        assert_eq!(
            parser.string_to_microseconds("294247-01-10T04:00:54.775807Z", false)?,
            Some(i64::MAX)
        );
        assert_eq!(
            parser.string_to_microseconds("-290308-12-21 19:59:05.224192Z", false)?,
            Some(i64::MIN)
        );
        assert_eq!(
            parser.string_to_microseconds("2024-01-01 00:00:00 PST", false)?,
            parser.string_to_microseconds("2024-01-01 08:00:00Z", false)?
        );
        assert_eq!(
            parser.string_to_microseconds("2024-01-01 01:00:00 GMT+01:00", false)?,
            parser.string_to_microseconds("2024-01-01 00:00:00Z", false)?
        );
        assert_eq!(
            parser.string_to_microseconds("  2024-05-01 12:00:00.1234567890  ", false)?,
            parser.string_to_microseconds("2024-05-01 12:00:00.123456", false)?
        );
        Ok(())
    }

    #[test]
    fn unformatted_parser_rejects_non_spark_syntax() -> Result<()> {
        let parser = TimestampParser::Ltz {
            default_timezone: "UTC".to_string(),
        };

        for value in [
            "-0200000-01-01 00:00:00",
            "2024-01-01 00:00:00+23:59",
            "2024-01-01t00:00:00",
            "2024-01-01 00:00:00z",
        ] {
            assert_eq!(parser.string_to_microseconds(value, true)?, None);
            assert!(parser.string_to_microseconds(value, false).is_err());
        }
        Ok(())
    }

    #[test]
    fn fixed_datetime_fast_path_matches_general_parser() -> Result<()> {
        for (fmt, samples) in [
            (
                "yyyy/MM/dd HH:mm:ss",
                vec![
                    "2026/11/28 04:05:00",
                    "2024/02/29 23:59:59",
                    "1970/01/01 00:00:00",
                    "2023/02/29 00:00:00",
                    "invalid",
                ],
            ),
            (
                "yyyy-MM-dd HH:mm:ss",
                vec![
                    "2026-11-28 04:05:00",
                    "2000-01-01 12:34:56",
                    "2024-13-01 00:00:00",
                ],
            ),
        ] {
            let general = DateTimeFormat::for_parsing(fmt)?;
            let fast = FixedDateTimePattern::from_format(fmt)
                .ok_or_else(|| exec_datafusion_err!("expected fast path for {fmt}"))?;
            let parser = TimestampParser::Ltz {
                default_timezone: "UTC".to_string(),
            };
            for sample in samples {
                let expected = parser.formatted_string_to_microseconds(sample, &general, true)?;
                let actual = fast.parse_local_micros(sample);
                assert_eq!(actual, expected, "fmt={fmt} sample={sample}");
            }
        }
        Ok(())
    }
}
