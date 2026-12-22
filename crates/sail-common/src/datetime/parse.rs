// SPDX-License-Identifier: Apache-2.0

// [CREDIT]: https://github.com/apache/spark/blob/98bc0212c94705434471627068f41e374ccab143/sql/api/src/main/scala/org/apache/spark/sql/catalyst/util/SparkDateTimeUtils.scala#L577-L1190

use std::borrow::Cow;

use arrow::datatypes::TimeUnit;

use crate::datetime::calendar::{
    MICROS_PER_MILLI, MICROS_PER_SECOND, NANOS_PER_MICRO, civil_from_days, civil_to_micros_i64,
    civil_to_micros_i128, date32_from_civil, ticks_per_day, ticks_per_second,
};
use crate::datetime::system_now_utc_micros;
use crate::datetime::timezone::{LocalSafeSpan, SparkTimeZone};
use crate::error::{CommonError, CommonResult};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedTimestamp<'a> {
    pub segments: [i64; 9],
    pub timezone: Option<Cow<'a, str>>,
    pub just_time: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeParseError {
    InvalidPrecision(usize),
    InvalidSyntax,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TimestampParseError {
    InvalidSyntax,
    InvalidTimeZone(String),
    Overflow,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TimestampParseOptions {
    pub allow_tz_for_ntz: bool,
    /// When `false` (default for Delta/Iceberg/lakehouse options) or `!is_ltz`,
    /// time-only strings (`T12:34:56`, `12:34:56`) are rejected per Spark `SparkDateTimeUtils.scala:988`.
    pub allow_just_time: bool,
    /// Cached `current_date_days` in `default_tz`; automatically ignored when the input carries
    /// an embedded timezone overriding `default_tz`.
    pub just_time_date_days: Option<i32>,
    pub now_utc_micros: Option<i64>,
}

/// Per-batch cache for vectorized ISO timestamp string parsing.
#[derive(Clone, Debug, Default)]
pub struct TimestampParseCache {
    pub local_span: Option<LocalSafeSpan>,
    pub last_embedded_tz: Option<(Box<str>, SparkTimeZone)>,
}

/// Reusable pre-parsed unformatted ISO timestamp parser (defaulting `allow_special: false`
/// for Hive partition discovery, Delta CDF, and lakehouse options).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimestampParser {
    is_ltz: bool,
    default_tz: SparkTimeZone,
    allow_special: bool,
    allow_just_time: bool,
}

impl TimestampParser {
    #[inline]
    pub const fn ltz(default_tz: SparkTimeZone) -> Self {
        Self {
            is_ltz: true,
            default_tz,
            allow_special: false,
            allow_just_time: false,
        }
    }

    #[inline]
    pub const fn ntz() -> Self {
        Self {
            is_ltz: false,
            default_tz: SparkTimeZone::UTC,
            allow_special: false,
            allow_just_time: false,
        }
    }

    #[inline]
    pub fn try_ltz(default_timezone: &str) -> CommonResult<Self> {
        Ok(Self::ltz(SparkTimeZone::parse(default_timezone)?))
    }

    #[inline]
    pub const fn with_allow_special(mut self, allow_special: bool) -> Self {
        self.allow_special = allow_special;
        self
    }

    #[inline]
    pub const fn with_allow_just_time(mut self, allow_just_time: bool) -> Self {
        self.allow_just_time = allow_just_time;
        self
    }

    #[inline]
    pub fn parse_unformatted_to_unit(
        &self,
        value: &str,
        unit: TimeUnit,
    ) -> Result<i64, TimestampParseError> {
        if self.allow_special && parse_special_datetime(value).is_some() {
            return evaluate_special_timestamp(
                value,
                &self.default_tz,
                system_now_utc_micros(),
                self.is_ltz,
                unit,
            )
            .ok_or(TimestampParseError::Overflow);
        }
        parse_iso_timestamp_ticks(
            value,
            unit,
            self.is_ltz,
            &self.default_tz,
            TimestampParseOptions {
                allow_tz_for_ntz: true,
                allow_just_time: self.allow_just_time,
                just_time_date_days: None,
                now_utc_micros: None,
            },
        )
    }

    #[inline]
    pub fn parse_unformatted(&self, value: &str) -> CommonResult<i64> {
        self.parse_unformatted_to_unit(value, TimeUnit::Microsecond)
            .map_err(|err| match err {
                TimestampParseError::Overflow => CommonError::invalid(format!(
                    "[DATETIME_OVERFLOW] Timestamp overflow converting '{value}' to Microsecond"
                )),
                TimestampParseError::InvalidTimeZone(tz) => CommonError::invalid(format!(
                    "[INVALID_TIMEZONE] The timezone '{tz}' is invalid"
                )),
                TimestampParseError::InvalidSyntax => {
                    let target = if self.is_ltz {
                        "TIMESTAMP"
                    } else {
                        "TIMESTAMP_NTZ"
                    };
                    CommonError::invalid(format!(
                        "[CAST_INVALID_INPUT] The value '{value}' of the type \"STRING\" cannot be cast to \"{target}\" because it is malformed."
                    ))
                }
            })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SpecialDatetimeKind {
    Epoch,
    Now,
    Today,
    Tomorrow,
    Yesterday,
}

#[inline]
fn is_valid_timestamp_digits(segment: usize, digits: usize) -> bool {
    segment == 6
        || (segment == 0 && (4..=6).contains(&digits))
        || (segment == 7 && digits <= 2)
        || (segment != 0 && segment != 6 && segment != 7 && (1..=2).contains(&digits))
}

#[inline]
fn is_valid_date_digits(segment: usize, digits: usize) -> bool {
    (segment == 0 && (4..=7).contains(&digits)) || (segment != 0 && (1..=2).contains(&digits))
}

#[inline]
fn trim_spark_bounds(bytes: &[u8]) -> Option<(usize, usize)> {
    let is_ws = |b: u8| b <= b' ' || b == 0x7f;
    let start = bytes.iter().position(|&b| !is_ws(b))?;
    let end = bytes.iter().rposition(|&b| !is_ws(b))? + 1;
    (start < end).then_some((start, end))
}

/// Counts decimal digits immediately following the first `.` in `value`.
#[inline]
pub fn fractional_seconds_digits(value: &str) -> usize {
    value
        .find('.')
        .and_then(|dot| value.as_bytes().get(dot + 1..))
        .map_or(0, |after| {
            after.iter().take_while(|b| b.is_ascii_digit()).count()
        })
}

/// Splits a Spark timestamp string into numeric/timezone components (`segments[6]` in microseconds)
/// plus the 3-digit sub-microsecond nanosecond remainder (`0..=999`).
pub fn parse_timestamp_string_nanos(value: &str) -> Option<(ParsedTimestamp<'_>, u32)> {
    let bytes = value.as_bytes();
    let (start, end) = trim_spark_bounds(bytes)?;

    let mut segments: [i64; 9] = [1, 1, 1, 0, 0, 0, 0, 0, 0];
    let (mut segment, mut current_value, mut current_digits) = (0usize, 0i64, 0usize);
    let (mut fractional_digits, mut nanos_within_micro) = (0usize, 0u32);
    let (mut just_time, mut timezone, mut year_sign) = (false, None, None);
    let mut position = start;

    if let Some(&first) = bytes.get(position)
        && (first == b'-' || first == b'+')
    {
        year_sign = Some(if first == b'-' { -1i64 } else { 1i64 });
        position += 1;
    }

    let commit =
        |segs: &mut [i64; 9], target: usize, digits: &mut usize, val: &mut i64| -> Option<()> {
            if !is_valid_timestamp_digits(target, *digits) {
                return None;
            }
            *segs.get_mut(target)? = *val;
            *val = 0;
            *digits = 0;
            Some(())
        };

    while position < end {
        let &byte = bytes.get(position)?;
        if byte.is_ascii_digit() {
            if segment == 6 {
                fractional_digits += 1;
            }
            if segment != 6 || current_digits < 6 {
                current_value = current_value
                    .checked_mul(10)?
                    .checked_add(i64::from(byte - b'0'))?;
            } else if current_digits < 9 {
                nanos_within_micro = nanos_within_micro * 10 + u32::from(byte - b'0');
            }
            current_digits += 1;
        } else if position == 0 && byte == b'T' {
            just_time = true;
            segment += 3;
        } else if segment < 2 && byte == b'-' {
            commit(
                &mut segments,
                segment,
                &mut current_digits,
                &mut current_value,
            )?;
            segment += 1;
        } else if segment == 0 && byte == b':' && year_sign.is_none() {
            just_time = true;
            commit(&mut segments, 3, &mut current_digits, &mut current_value)?;
            segment = 4;
        } else if (segment == 2 && (byte == b' ' || byte == b'T'))
            || ((segment == 3 || segment == 4) && byte == b':')
        {
            commit(
                &mut segments,
                segment,
                &mut current_digits,
                &mut current_value,
            )?;
            segment += 1;
        } else if segment == 5 || segment == 6 {
            commit(
                &mut segments,
                segment,
                &mut current_digits,
                &mut current_value,
            )?;
            if byte == b'.' && segment == 5 {
                segment = 6;
            } else {
                segment = 7;
                timezone = Some(Cow::Borrowed(value.get(position..end)?));
                break;
            }
        } else {
            return None;
        }
        position += 1;
    }

    commit(
        &mut segments,
        segment,
        &mut current_digits,
        &mut current_value,
    )?;

    for _ in fractional_digits..6 {
        let slot = segments.get_mut(6)?;
        *slot = slot.checked_mul(10)?;
    }
    for _ in fractional_digits.min(9).saturating_sub(6)..3 {
        nanos_within_micro *= 10;
    }
    let year_slot = segments.get_mut(0)?;
    *year_slot = year_slot.checked_mul(year_sign.unwrap_or(1))?;

    Some((
        ParsedTimestamp {
            segments,
            timezone,
            just_time,
        },
        nanos_within_micro,
    ))
}

pub fn parse_timestamp_string(value: &str) -> Option<ParsedTimestamp<'_>> {
    parse_timestamp_string_nanos(value).map(|(parsed, _)| parsed)
}

/// Single-pass Spark ISO timestamp parser with `LocalSafeSpan` and 1-slot embedded TZ caching.
pub fn parse_iso_timestamp_ticks_with_cache(
    value: &str,
    unit: TimeUnit,
    is_ltz: bool,
    default_tz: &SparkTimeZone,
    opts: TimestampParseOptions,
    cache: &mut TimestampParseCache,
) -> Result<i64, TimestampParseError> {
    let (parsed, sub_micro_nanos) =
        parse_timestamp_string_nanos(value).ok_or(TimestampParseError::InvalidSyntax)?;
    if parsed.just_time && (!is_ltz || !opts.allow_just_time) {
        return Err(TimestampParseError::InvalidSyntax);
    }

    let [
        mut year,
        mut month,
        mut day,
        hour,
        minute,
        second,
        micros,
        _,
        _,
    ] = parsed.segments;
    if !(0..24).contains(&hour)
        || !(0..60).contains(&minute)
        || !(0..60).contains(&second)
        || !(0..1_000_000).contains(&micros)
    {
        return Err(TimestampParseError::InvalidSyntax);
    }

    let has_embedded_tz = parsed.timezone.is_some();
    let effective_tz = match parsed.timezone.as_deref() {
        Some(raw_tz) => {
            if !is_ltz && !opts.allow_tz_for_ntz {
                return Err(TimestampParseError::InvalidSyntax);
            }
            if let Some((cached_raw, cached_tz)) = &cache.last_embedded_tz
                && cached_raw.as_ref() == raw_tz
            {
                *cached_tz
            } else {
                let parsed_tz = SparkTimeZone::parse_embedded(raw_tz)
                    .map_err(|_| TimestampParseError::InvalidTimeZone(raw_tz.to_string()))?;
                cache.last_embedded_tz = Some((Box::from(raw_tz), parsed_tz));
                parsed_tz
            }
        }
        None => *default_tz,
    };

    if parsed.just_time {
        let days = match opts.just_time_date_days.filter(|_| !has_embedded_tz) {
            Some(d) => d,
            None => effective_tz
                .current_date_days(opts.now_utc_micros.unwrap_or_else(system_now_utc_micros))
                .ok_or(TimestampParseError::Overflow)?,
        };
        let (y, m, d) = civil_from_days(i64::from(days));
        (year, month, day) = (y, i64::from(m), i64::from(d));
    }

    let month_u8 = u8::try_from(month).map_err(|_| TimestampParseError::InvalidSyntax)?;
    let day_u8 = u8::try_from(day).map_err(|_| TimestampParseError::InvalidSyntax)?;

    // Fast i64 path (covers 100% of dates within ±292,000 years with zero i128 divisions).
    if let Some(local_us) = civil_to_micros_i64(
        year,
        month_u8,
        day_u8,
        hour as u8,
        minute as u8,
        second as u8,
        micros as u32,
    ) {
        let utc_us_opt = if is_ltz {
            if !has_embedded_tz {
                effective_tz.local_to_utc_ticks_with_span(
                    local_us,
                    TimeUnit::Microsecond,
                    &mut cache.local_span,
                )
            } else {
                effective_tz.local_to_utc_ticks(local_us, TimeUnit::Microsecond)
            }
        } else {
            Some(local_us)
        };
        if let Some(utc_us) = utc_us_opt {
            let fast = match unit {
                TimeUnit::Second => Some(utc_us.div_euclid(MICROS_PER_SECOND)),
                TimeUnit::Millisecond => Some(utc_us.div_euclid(MICROS_PER_MILLI)),
                TimeUnit::Microsecond => Some(utc_us),
                TimeUnit::Nanosecond => utc_us
                    .checked_mul(NANOS_PER_MICRO)
                    .and_then(|ns| ns.checked_add(i64::from(sub_micro_nanos))),
            };
            if let Some(ticks) = fast {
                return Ok(ticks);
            }
        }
    }

    // Exact i128 fallback for boundary dates (outside ±292k years or `i64::MIN` nanoseconds).
    let local_micros = civil_to_micros_i128(
        year,
        month_u8,
        day_u8,
        hour as u8,
        minute as u8,
        second as u8,
        micros as u32,
    )
    .ok_or(TimestampParseError::InvalidSyntax)?;

    let utc_micros = if is_ltz {
        effective_tz
            .local_to_utc_micros_wide_i128(local_micros, None, false)
            .ok_or(TimestampParseError::Overflow)?
    } else {
        local_micros
    };

    let ticks = match unit {
        TimeUnit::Second => utc_micros.div_euclid(i128::from(MICROS_PER_SECOND)),
        TimeUnit::Millisecond => utc_micros.div_euclid(i128::from(MICROS_PER_MILLI)),
        TimeUnit::Microsecond => utc_micros,
        TimeUnit::Nanosecond => utc_micros
            .checked_mul(i128::from(NANOS_PER_MICRO))
            .and_then(|ns| ns.checked_add(i128::from(sub_micro_nanos)))
            .ok_or(TimestampParseError::Overflow)?,
    };
    i64::try_from(ticks).map_err(|_| TimestampParseError::Overflow)
}

/// Parses a Spark ISO timestamp string directly into `i64` ticks in `unit` (`is_ltz == true` for
/// `TIMESTAMP`, `false` for `TIMESTAMP_NTZ`).
#[inline]
pub fn parse_iso_timestamp_ticks(
    value: &str,
    unit: TimeUnit,
    is_ltz: bool,
    default_tz: &SparkTimeZone,
    opts: TimestampParseOptions,
) -> Result<i64, TimestampParseError> {
    let mut cache = TimestampParseCache::default();
    parse_iso_timestamp_ticks_with_cache(value, unit, is_ltz, default_tz, opts, &mut cache)
}

/// Parses a Spark ISO date string into Arrow `Date32` epoch days (`maxDigitsYear = 7`).
pub fn parse_date_string(value: &str) -> Option<i32> {
    let bytes = value.as_bytes();
    let (start, end) = trim_spark_bounds(bytes)?;

    let mut segments: [i64; 3] = [1, 1, 1];
    let (mut sign, mut segment, mut current_value, mut current_digits) =
        (1i64, 0usize, 0i64, 0usize);
    let mut pos = start;

    if let Some(&first) = bytes.get(pos)
        && (first == b'-' || first == b'+')
    {
        sign = if first == b'-' { -1 } else { 1 };
        pos += 1;
    }

    while pos < end {
        let &b = bytes.get(pos)?;
        if segment < 3 && (b == b' ' || b == b'T') {
            break;
        }
        if segment < 2 && b == b'-' {
            if !is_valid_date_digits(segment, current_digits) {
                return None;
            }
            *segments.get_mut(segment)? = current_value;
            (current_value, current_digits) = (0, 0);
            segment += 1;
        } else if b.is_ascii_digit() {
            current_value = current_value
                .checked_mul(10)?
                .checked_add(i64::from(b - b'0'))?;
            current_digits += 1;
        } else {
            return None;
        }
        pos += 1;
    }

    if !is_valid_date_digits(segment, current_digits) || (segment < 2 && pos < end) {
        return None;
    }
    *segments.get_mut(segment)? = current_value;
    let [raw_year, raw_month, raw_day] = segments;
    date32_from_civil(
        sign.checked_mul(raw_year)?,
        u8::try_from(raw_month).ok()?,
        u8::try_from(raw_day).ok()?,
    )
}

/// Parses a Spark `TIME` string into nanoseconds since midnight (`0..86_400_000_000_000`).
pub fn parse_time_nanoseconds(value: &str) -> Option<i64> {
    let trimmed = value.trim_end_matches(' ');
    let (clock, pm) = if trimmed.chars().count() > 2 {
        match trimmed.split_at_checked(trimmed.len().saturating_sub(2)) {
            Some((c, s)) if s.eq_ignore_ascii_case("AM") => (c, Some(false)),
            Some((c, s)) if s.eq_ignore_ascii_case("PM") => (c, Some(true)),
            _ => (trimmed, None),
        }
    } else {
        (trimmed, None)
    };

    let (parsed, sub_micro_nanos) = parse_timestamp_string_nanos(clock)?;
    let [_, _, _, hour, minute, second, micros, _, _] = parsed.segments;
    if !parsed.just_time
        || parsed.timezone.is_some()
        || !(0..60).contains(&minute)
        || !(0..60).contains(&second)
    {
        return None;
    }
    let hour = match pm {
        Some(is_pm) if (1..=12).contains(&hour) => hour % 12 + if is_pm { 12 } else { 0 },
        None if (0..24).contains(&hour) => hour,
        _ => return None,
    };
    Some(
        ((hour * 60 + minute) * 60 + second) * 1_000_000_000
            + micros * 1_000
            + i64::from(sub_micro_nanos),
    )
}

pub fn parse_time_string_with_precision(value: &str) -> Result<(i64, u8), TimeParseError> {
    let frac_digits = fractional_seconds_digits(value);
    if frac_digits > 9 {
        return Err(TimeParseError::InvalidPrecision(frac_digits));
    }
    let nanos = parse_time_nanoseconds(value).ok_or(TimeParseError::InvalidSyntax)?;
    Ok((nanos, frac_digits as u8))
}

/// Splits a trimmed special-datetime candidate into `(word, trailing_timezone)` per Spark
/// `DateTimeUtils.extractSpecialValue` (`"""(\p{Alpha}+)\p{Blank}*(.*)""".r`).
pub fn extract_trailing_tz(value: &str) -> Option<(&str, &str)> {
    let trimmed = value.trim_matches(|c: char| c <= ' ');
    let bytes = trimmed.as_bytes();
    if trimmed.len() < 3 || !bytes.first().is_some_and(u8::is_ascii_alphabetic) {
        return None;
    }
    let word_len = bytes.iter().take_while(|b| b.is_ascii_alphabetic()).count();
    let (word, rest) = (trimmed.get(..word_len)?, trimmed.get(word_len..)?);
    if rest.bytes().any(|b| b == b'\n' || b == b'\r') {
        return None;
    }
    Some((word, rest.trim_start_matches([' ', '\t'])))
}

/// Parses Spark special datetime shorthands (`epoch`, `now`, `today`, `tomorrow`, `yesterday`).
pub fn parse_special_datetime(value: &str) -> Option<SpecialDatetimeKind> {
    let (word, tz) = extract_trailing_tz(value)?;
    let kind = if word.eq_ignore_ascii_case("epoch") {
        SpecialDatetimeKind::Epoch
    } else if word.eq_ignore_ascii_case("now") {
        if !tz.is_empty() {
            return None;
        }
        SpecialDatetimeKind::Now
    } else if word.eq_ignore_ascii_case("today") {
        SpecialDatetimeKind::Today
    } else if word.eq_ignore_ascii_case("tomorrow") {
        SpecialDatetimeKind::Tomorrow
    } else if word.eq_ignore_ascii_case("yesterday") {
        SpecialDatetimeKind::Yesterday
    } else {
        return None;
    };
    if !tz.is_empty() && SparkTimeZone::parse(tz).is_err() {
        return None;
    }
    Some(kind)
}

pub fn evaluate_special_date(
    value: &str,
    zone: &SparkTimeZone,
    now_utc_micros: i64,
) -> Option<i32> {
    match parse_special_datetime(value)? {
        SpecialDatetimeKind::Epoch => Some(0),
        SpecialDatetimeKind::Now | SpecialDatetimeKind::Today => {
            zone.current_date_days(now_utc_micros)
        }
        SpecialDatetimeKind::Tomorrow => zone.current_date_days(now_utc_micros)?.checked_add(1),
        SpecialDatetimeKind::Yesterday => zone.current_date_days(now_utc_micros)?.checked_sub(1),
    }
}

pub fn evaluate_special_timestamp(
    value: &str,
    zone: &SparkTimeZone,
    now_utc_micros: i64,
    is_ltz: bool,
    unit: TimeUnit,
) -> Option<i64> {
    let utc_micros = match parse_special_datetime(value)? {
        SpecialDatetimeKind::Epoch => 0,
        SpecialDatetimeKind::Now => {
            if is_ltz {
                now_utc_micros
            } else {
                zone.utc_to_local_micros(now_utc_micros)?
            }
        }
        kind @ (SpecialDatetimeKind::Today
        | SpecialDatetimeKind::Tomorrow
        | SpecialDatetimeKind::Yesterday) => {
            let base = zone.current_date_days(now_utc_micros)?;
            let days = match kind {
                SpecialDatetimeKind::Today => base,
                SpecialDatetimeKind::Tomorrow => base.checked_add(1)?,
                SpecialDatetimeKind::Yesterday => base.checked_sub(1)?,
                _ => base,
            };
            return if is_ltz {
                zone.days_to_utc_ticks(days, unit)
            } else {
                i64::from(days).checked_mul(ticks_per_day(unit))
            };
        }
    };
    let tps = ticks_per_second(unit);
    if tps < MICROS_PER_SECOND {
        Some(utc_micros.div_euclid(MICROS_PER_SECOND / tps))
    } else if tps == MICROS_PER_SECOND {
        Some(utc_micros)
    } else {
        utc_micros.checked_mul(tps / MICROS_PER_SECOND)
    }
}
