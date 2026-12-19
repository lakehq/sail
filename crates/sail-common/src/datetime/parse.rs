// SPDX-License-Identifier: Apache-2.0

// [CREDIT]: https://github.com/apache/spark/blob/98bc0212c94705434471627068f41e374ccab143/sql/api/src/main/scala/org/apache/spark/sql/catalyst/util/SparkDateTimeUtils.scala#L577-L1190

use std::borrow::Cow;

use crate::datetime::calendar::{date32_from_civil, days_from_civil};
use crate::datetime::timezone::SparkTimeZone;

/// The parsed pieces of a Spark ISO timestamp string: nine integer segments
/// (`year, month, day, hour, minute, second, microseconds`, and two spare zone
/// segments), an optional zero-copy timezone suffix, and whether only a time was given.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedTimestamp<'a> {
    pub segments: [i64; 9],
    pub timezone: Option<Cow<'a, str>>,
    pub just_time: bool,
}

/// Errors returned when parsing a typed SQL `TIME '...'` literal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeParseError {
    /// Fractional seconds contain more than 9 digits (`[INVALID_TIME_LITERAL_PRECISION]`).
    InvalidPrecision(usize),
    /// String is not a valid Spark time representation.
    InvalidSyntax,
}

#[inline]
fn is_valid_timestamp_digits(segment: usize, digits: usize) -> bool {
    const MAX_DIGITS_YEAR: usize = 6;
    segment == 6
        || (segment == 0 && (4..=MAX_DIGITS_YEAR).contains(&digits))
        || (segment == 7 && digits <= 2)
        || (segment != 0 && segment != 6 && segment != 7 && (1..=2).contains(&digits))
}

#[inline]
fn is_valid_date_digits(segment: usize, digits: usize) -> bool {
    const MAX_DIGITS_YEAR: usize = 7;
    (segment == 0 && (4..=MAX_DIGITS_YEAR).contains(&digits))
        || (segment != 0 && (1..=2).contains(&digits))
}

#[inline]
fn is_whitespace_or_iso_control(value: u8) -> bool {
    value <= b' ' || value == 0x7f
}

/// Counts decimal digits immediately following the first `.` in `value` (`0` if none),
/// matching `SparkDateTimeUtils.fractionalSecondsDigits`.
#[inline]
pub fn fractional_seconds_digits(value: &str) -> usize {
    let Some(dot) = value.find('.') else {
        return 0;
    };
    let Some(after) = value.as_bytes().get(dot + 1..) else {
        return 0;
    };
    after.iter().take_while(|b| b.is_ascii_digit()).count()
}

/// Splits a Spark timestamp string into numeric/timezone components (`segments[6]` in microseconds)
/// plus the 3-digit sub-microsecond nanosecond remainder (`0..=999` from fractional digits 7–9;
/// digits beyond the 9th are dropped per `SparkDateTimeUtils.parseTimestampString`).
pub fn parse_timestamp_string_nanos(value: &str) -> Option<(ParsedTimestamp<'_>, u32)> {
    let bytes = value.as_bytes();
    let mut segments: [i64; 9] = [1, 1, 1, 0, 0, 0, 0, 0, 0];
    let mut segment = 0usize;
    let mut current_value = 0i64;
    let mut current_digits = 0usize;

    let mut start = 0usize;
    while let Some(&b) = bytes.get(start) {
        if !is_whitespace_or_iso_control(b) {
            break;
        }
        start += 1;
    }
    let mut end = bytes.len();
    while end > start {
        let Some(&b) = bytes.get(end - 1) else {
            break;
        };
        if !is_whitespace_or_iso_control(b) {
            break;
        }
        end -= 1;
    }
    if start == end {
        return None;
    }

    let mut fractional_digits = 0usize;
    let mut nanos_within_micro = 0u32;
    let mut just_time = false;
    let mut timezone = None;
    let mut year_sign = None;
    let mut position = start;
    if let Some(&first) = bytes.get(position)
        && (first == b'-' || first == b'+')
    {
        year_sign = Some(if first == b'-' { -1i64 } else { 1i64 });
        position += 1;
    }

    while position < end {
        let &byte = bytes.get(position)?;
        if byte.is_ascii_digit() {
            let parsed = i64::from(byte - b'0');
            if segment == 6 {
                fractional_digits += 1;
            }
            if segment != 6 || current_digits < 6 {
                current_value = current_value.checked_mul(10)?.checked_add(parsed)?;
            } else if current_digits < 9 {
                nanos_within_micro = nanos_within_micro * 10 + u32::from(byte - b'0');
            }
            current_digits += 1;
        } else if position == 0 && byte == b'T' {
            just_time = true;
            segment += 3;
        } else if segment < 2 {
            if byte == b'-' {
                if !is_valid_timestamp_digits(segment, current_digits) {
                    return None;
                }
                if let Some(slot) = segments.get_mut(segment) {
                    *slot = current_value;
                }
                current_value = 0;
                current_digits = 0;
                segment += 1;
            } else if segment == 0 && byte == b':' && year_sign.is_none() {
                just_time = true;
                if !is_valid_timestamp_digits(3, current_digits) {
                    return None;
                }
                if let Some(slot) = segments.get_mut(3) {
                    *slot = current_value;
                }
                current_value = 0;
                current_digits = 0;
                segment = 4;
            } else {
                return None;
            }
        } else if segment == 2 {
            if byte == b' ' || byte == b'T' {
                if !is_valid_timestamp_digits(segment, current_digits) {
                    return None;
                }
                if let Some(slot) = segments.get_mut(2) {
                    *slot = current_value;
                }
                current_value = 0;
                current_digits = 0;
                segment += 1;
            } else {
                return None;
            }
        } else if segment == 3 || segment == 4 {
            if byte == b':' {
                if !is_valid_timestamp_digits(segment, current_digits) {
                    return None;
                }
                if let Some(slot) = segments.get_mut(segment) {
                    *slot = current_value;
                }
                current_value = 0;
                current_digits = 0;
                segment += 1;
            } else {
                return None;
            }
        } else if segment == 5 || segment == 6 {
            if byte == b'.' && segment == 5 {
                if !is_valid_timestamp_digits(segment, current_digits) {
                    return None;
                }
                if let Some(slot) = segments.get_mut(5) {
                    *slot = current_value;
                }
                current_value = 0;
                current_digits = 0;
                segment += 1;
            } else {
                if !is_valid_timestamp_digits(segment, current_digits) {
                    return None;
                }
                if let Some(slot) = segments.get_mut(segment) {
                    *slot = current_value;
                }
                current_value = 0;
                current_digits = 0;
                segment += 1;
                timezone = Some(Cow::Borrowed(value.get(position..end)?));
                position = end - 1;
            }
            if segment == 6 && byte != b'.' {
                segment += 1;
            }
        } else if segment < segments.len() && (byte == b':' || byte == b' ') {
            if !is_valid_timestamp_digits(segment, current_digits) {
                return None;
            }
            if let Some(slot) = segments.get_mut(segment) {
                *slot = current_value;
            }
            current_value = 0;
            current_digits = 0;
            segment += 1;
        } else {
            return None;
        }
        position += 1;
    }

    if segment >= segments.len() || !is_valid_timestamp_digits(segment, current_digits) {
        return None;
    }
    if let Some(slot) = segments.get_mut(segment) {
        *slot = current_value;
    }

    let mut micro_digits = fractional_digits;
    while micro_digits < 6 {
        if let Some(slot) = segments.get_mut(6) {
            *slot = slot.checked_mul(10)?;
        }
        micro_digits += 1;
    }

    let mut sub_micro_digits = fractional_digits.min(9).saturating_sub(6);
    while sub_micro_digits < 3 {
        nanos_within_micro *= 10;
        sub_micro_digits += 1;
    }

    if let Some(slot) = segments.get_mut(0) {
        *slot = slot.checked_mul(year_sign.unwrap_or(1))?;
    }
    Some((
        ParsedTimestamp {
            segments,
            timezone,
            just_time,
        },
        nanos_within_micro,
    ))
}

/// Splits a Spark timestamp string into numeric and timezone components (`segments[6]` in microseconds).
pub fn parse_timestamp_string(value: &str) -> Option<ParsedTimestamp<'_>> {
    parse_timestamp_string_nanos(value).map(|(parsed, _)| parsed)
}

/// Parses a Spark ISO date string into Arrow `Date32` epoch days (`maxDigitsYear = 7`),
/// matching `SparkDateTimeUtils.stringToDate`.
pub fn parse_date_string(value: &str) -> Option<i32> {
    let bytes = value.as_bytes();
    let mut start = 0usize;
    while let Some(&b) = bytes.get(start) {
        if !is_whitespace_or_iso_control(b) {
            break;
        }
        start += 1;
    }
    let mut end = bytes.len();
    while end > start {
        let Some(&b) = bytes.get(end - 1) else {
            break;
        };
        if !is_whitespace_or_iso_control(b) {
            break;
        }
        end -= 1;
    }
    if start == end {
        return None;
    }

    let mut segments: [i64; 3] = [1, 1, 1];
    let mut sign = 1i64;
    let mut segment = 0usize;
    let mut current_value = 0i64;
    let mut current_digits = 0usize;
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
            if let Some(slot) = segments.get_mut(segment) {
                *slot = current_value;
            }
            current_value = 0;
            current_digits = 0;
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

    if !is_valid_date_digits(segment, current_digits) {
        return None;
    }
    // For `yyyy` and `yyyy-[m]m` forms, the entire trimmed input must be consumed.
    if segment < 2 && pos < end {
        return None;
    }
    if let Some(slot) = segments.get_mut(segment) {
        *slot = current_value;
    }

    let [raw_year, raw_month, raw_day] = segments;
    let year = sign.checked_mul(raw_year)?;
    let month = u8::try_from(raw_month).ok()?;
    let day = u8::try_from(raw_day).ok()?;
    date32_from_civil(year, month, day)
}

/// Parses a Spark `TIME` string into nanoseconds since midnight (`0..86_400_000_000_000`),
/// matching `SparkDateTimeUtils.stringToTime`.
pub fn parse_time_nanoseconds(value: &str) -> Option<i64> {
    let trimmed = value.trim_end_matches(' ');
    let char_count = trimmed.chars().count();
    let (clock, pm) = if char_count > 2 {
        match trimmed.split_at_checked(trimmed.len().saturating_sub(2)) {
            Some((clock, suffix)) if suffix.eq_ignore_ascii_case("AM") => (clock, Some(false)),
            Some((clock, suffix)) if suffix.eq_ignore_ascii_case("PM") => (clock, Some(true)),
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
    let seconds = (hour * 60 + minute) * 60 + second;
    Some(seconds * 1_000_000_000 + micros * 1_000 + i64::from(sub_micro_nanos))
}

/// Parses a typed SQL `TIME '...'` literal into `(nanoseconds_since_midnight, fractional_digits)`,
/// distinguishing `> 9` fractional digits (`TimeParseError::InvalidPrecision`) from syntax/range errors.
pub fn parse_time_string_with_precision(value: &str) -> Result<(i64, u8), TimeParseError> {
    let frac_digits = fractional_seconds_digits(value);
    if frac_digits > 9 {
        return Err(TimeParseError::InvalidPrecision(frac_digits));
    }
    let nanos = parse_time_nanoseconds(value).ok_or(TimeParseError::InvalidSyntax)?;
    Ok((nanos, frac_digits as u8))
}

/// Splits a trimmed special-datetime candidate (`epoch`, `now`, `today`, `tomorrow`, `yesterday`)
/// into `(word, trailing_timezone)` per Spark `DateTimeUtils.extractSpecialValue`.
pub fn extract_trailing_tz(value: &str) -> Option<(&str, &str)> {
    let trimmed = value.trim_matches(|c: char| c <= ' ');
    if trimmed.len() < 3 {
        return None;
    }
    let bytes = trimmed.as_bytes();
    if !bytes.first().is_some_and(u8::is_ascii_alphabetic) {
        return None;
    }
    let word_len = bytes.iter().take_while(|b| b.is_ascii_alphabetic()).count();
    let word = trimmed.get(..word_len)?;
    let rest = trimmed.get(word_len..)?;
    if rest.is_empty() {
        return Some((word, ""));
    }
    let blank_len = rest
        .as_bytes()
        .iter()
        .take_while(|&&b| b == b' ' || b == b'\t')
        .count();
    if blank_len == 0 {
        return None;
    }
    let tz = rest.get(blank_len..)?;
    Some((word, tz))
}

/// Returns whether `value` parses as a valid Spark timestamp string (including date, time,
/// and any embedded timezone suffix).
pub fn is_timestamp_string(value: &str) -> bool {
    let Some((parsed, _)) = parse_timestamp_string_nanos(value) else {
        return false;
    };
    if let Some(tz) = parsed.timezone.as_deref()
        && SparkTimeZone::parse_embedded(tz).is_err()
    {
        return false;
    }
    let [year, raw_month, raw_day, hour, minute, second, ..] = parsed.segments;
    if !parsed.just_time {
        let Ok(month) = u8::try_from(raw_month) else {
            return false;
        };
        let Ok(day) = u8::try_from(raw_day) else {
            return false;
        };
        if days_from_civil(year, month, day).is_none() {
            return false;
        }
    }
    (0..24).contains(&hour) && (0..60).contains(&minute) && (0..60).contains(&second)
}
