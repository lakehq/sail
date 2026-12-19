// SPDX-License-Identifier: Apache-2.0

use std::fmt::{self, Write};

use arrow::datatypes::TimeUnit;

use crate::datetime::calendar::{
    MILLIS_PER_DAY, NANOS_PER_DAY, NANOS_PER_MICRO, NANOS_PER_MILLI, SECONDS_PER_DAY,
    WideCivilDateTime, civil_from_days_wide, split_ticks_to_civil,
};
use crate::datetime::timezone::SparkTimeZone;
use crate::error::{CommonError, CommonResult};

/// Writes a proleptic Gregorian ISO-8601 date (`uuuu-MM-dd` with `SignStyle::EXCEEDS_PAD` width 4)
/// directly into `w` with zero heap allocations.
#[inline]
pub fn write_iso_date(w: &mut (impl Write + ?Sized), year: i64, month: u8, day: u8) -> fmt::Result {
    if year >= 10_000 {
        write!(w, "+{year}-{month:02}-{day:02}")
    } else if year >= 0 {
        write!(w, "{year:04}-{month:02}-{day:02}")
    } else if year >= -9_999 {
        write!(w, "-{:04}-{month:02}-{day:02}", -year)
    } else {
        write!(w, "-{}-{month:02}-{day:02}", year.unsigned_abs())
    }
}

/// Writes minimal trailing-zero-stripped fractional seconds (`""` when `nanos == 0`,
/// else `".fff..."` up to 9 digits) directly into `w` with zero heap allocations.
#[inline]
pub fn write_iso_fraction(w: &mut (impl Write + ?Sized), nanos: u32) -> fmt::Result {
    if nanos == 0 {
        return Ok(());
    }
    let mut buf = [b'0'; 9];
    let mut v = nanos;
    for slot in buf.iter_mut().rev() {
        *slot = b'0' + (v % 10) as u8;
        v /= 10;
    }
    let trimmed_len = buf
        .iter()
        .rposition(|&b| b != b'0')
        .map_or(0, |last| last + 1);
    if let Some(slice) = buf.get(..trimmed_len)
        && let Ok(s) = core::str::from_utf8(slice)
    {
        w.write_char('.')?;
        w.write_str(s)?;
    }
    Ok(())
}

/// Writes `HH:mm:ss[.fffffffff]` from validated `(hour, minute, second, nanosecond)`.
#[inline]
pub fn write_iso_wall_time(
    w: &mut (impl Write + ?Sized),
    hour: u8,
    minute: u8,
    second: u8,
    nanosecond: u32,
) -> fmt::Result {
    write!(w, "{hour:02}:{minute:02}:{second:02}")?;
    write_iso_fraction(w, nanosecond)
}

/// Writes a `WideCivilDateTime` in Spark ISO format (`uuuu-MM-dd HH:mm:ss[.fffffffff]`).
#[inline]
pub fn write_iso_civil_datetime(
    w: &mut (impl Write + ?Sized),
    dt: &WideCivilDateTime,
    sep: char,
) -> fmt::Result {
    write_iso_date(w, dt.year, dt.month, dt.day)?;
    w.write_char(sep)?;
    write_iso_wall_time(w, dt.hour, dt.minute, dt.second, dt.nanosecond)
}

/// Writes an Arrow `Date32` (`days` since `1970-01-01`) into `w` across the full `i32` range.
#[inline]
pub fn write_iso_date32(w: &mut (impl Write + ?Sized), days: i32) -> CommonResult<()> {
    let (y, m, d) = civil_from_days_wide(i64::from(days))
        .ok_or_else(|| CommonError::invalid(format!("Failed to convert {days} to Date32")))?;
    write_iso_date(w, y, m, d).map_err(|e| CommonError::internal(e.to_string()))
}

/// Formats an Arrow `Date32` as a `String`.
pub fn format_iso_date32(days: i32) -> CommonResult<String> {
    let mut out = String::with_capacity(12);
    write_iso_date32(&mut out, days)?;
    Ok(out)
}

/// Writes an Arrow `Date64` (`millis` since `1970-01-01`) as date-only `uuuu-MM-dd` using
/// Euclidean floor division (`millis.div_euclid(86_400_000)`).
#[inline]
pub fn write_iso_date64(w: &mut (impl Write + ?Sized), millis: i64) -> CommonResult<()> {
    let days = millis.div_euclid(MILLIS_PER_DAY);
    let (y, m, d) = civil_from_days_wide(days)
        .ok_or_else(|| CommonError::invalid(format!("Failed to convert {millis} to Date64")))?;
    write_iso_date(w, y, m, d).map_err(|e| CommonError::internal(e.to_string()))
}

/// Formats an Arrow `Date64` as a `String`.
pub fn format_iso_date64(millis: i64) -> CommonResult<String> {
    let mut out = String::with_capacity(12);
    write_iso_date64(&mut out, millis)?;
    Ok(out)
}

/// Writes an Arrow `Time32(Second)` value into `w`, rejecting values outside `[0, 86_400)`.
#[inline]
pub fn write_iso_time32_seconds(w: &mut (impl Write + ?Sized), seconds: i32) -> CommonResult<()> {
    if !(0..SECONDS_PER_DAY as i32).contains(&seconds) {
        return Err(CommonError::invalid(format!(
            "Failed to convert {seconds} to temporal for Time32(Second)"
        )));
    }
    let hour = (seconds / 3_600) as u8;
    let minute = ((seconds % 3_600) / 60) as u8;
    let second = (seconds % 60) as u8;
    write_iso_wall_time(w, hour, minute, second, 0)
        .map_err(|e| CommonError::internal(e.to_string()))
}

/// Formats an Arrow `Time32(Second)` as a `String`.
pub fn format_iso_time32_seconds(seconds: i32) -> CommonResult<String> {
    let mut out = String::with_capacity(8);
    write_iso_time32_seconds(&mut out, seconds)?;
    Ok(out)
}

/// Writes an Arrow `Time32(Millisecond)` value into `w`, rejecting values outside `[0, 86_400_000)`.
#[inline]
pub fn write_iso_time32_millis(w: &mut (impl Write + ?Sized), millis: i32) -> CommonResult<()> {
    if !(0..MILLIS_PER_DAY as i32).contains(&millis) {
        return Err(CommonError::invalid(format!(
            "Failed to convert {millis} to temporal for Time32(Millisecond)"
        )));
    }
    let secs = millis / 1_000;
    let nanos = ((millis % 1_000) as u32) * (NANOS_PER_MILLI as u32);
    let hour = (secs / 3_600) as u8;
    let minute = ((secs % 3_600) / 60) as u8;
    let second = (secs % 60) as u8;
    write_iso_wall_time(w, hour, minute, second, nanos)
        .map_err(|e| CommonError::internal(e.to_string()))
}

/// Formats an Arrow `Time32(Millisecond)` as a `String`.
pub fn format_iso_time32_millis(millis: i32) -> CommonResult<String> {
    let mut out = String::with_capacity(12);
    write_iso_time32_millis(&mut out, millis)?;
    Ok(out)
}

/// Writes an Arrow `Time64(Microsecond)` value into `w`, rejecting values outside `[0, 86_400_000_000)`.
#[inline]
pub fn write_iso_time64_micros(w: &mut (impl Write + ?Sized), micros: i64) -> CommonResult<()> {
    if !(0..86_400_000_000).contains(&micros) {
        return Err(CommonError::invalid(format!(
            "Failed to convert {micros} to temporal for Time64(Microsecond)"
        )));
    }
    let secs = micros / 1_000_000;
    let nanos = ((micros % 1_000_000) as u32) * (NANOS_PER_MICRO as u32);
    let hour = (secs / 3_600) as u8;
    let minute = ((secs % 3_600) / 60) as u8;
    let second = (secs % 60) as u8;
    write_iso_wall_time(w, hour, minute, second, nanos)
        .map_err(|e| CommonError::internal(e.to_string()))
}

/// Formats an Arrow `Time64(Microsecond)` as a `String`.
pub fn format_iso_time64_micros(micros: i64) -> CommonResult<String> {
    let mut out = String::with_capacity(15);
    write_iso_time64_micros(&mut out, micros)?;
    Ok(out)
}

/// Writes an Arrow `Time64(Nanosecond)` value into `w`, rejecting values outside `[0, 86_400_000_000_000)`.
#[inline]
pub fn write_iso_time64_nanos(w: &mut (impl Write + ?Sized), nanos: i64) -> CommonResult<()> {
    if !(0..NANOS_PER_DAY).contains(&nanos) {
        return Err(CommonError::invalid(format!(
            "Failed to convert {nanos} to temporal for Time64(Nanosecond)"
        )));
    }
    let secs = nanos / 1_000_000_000;
    let sub_nanos = (nanos % 1_000_000_000) as u32;
    let hour = (secs / 3_600) as u8;
    let minute = ((secs % 3_600) / 60) as u8;
    let second = (secs % 60) as u8;
    write_iso_wall_time(w, hour, minute, second, sub_nanos)
        .map_err(|e| CommonError::internal(e.to_string()))
}

/// Formats an Arrow `Time64(Nanosecond)` as a `String`.
pub fn format_iso_time64_nanos(nanos: i64) -> CommonResult<String> {
    let mut out = String::with_capacity(18);
    write_iso_time64_nanos(&mut out, nanos)?;
    Ok(out)
}

/// Writes a Spark ISO timestamp (`uuuu-MM-dd HH:mm:ss[.fffffffff]`) across the full `i64` range
/// for any `TimeUnit` and optional `SparkTimeZone` (`None` for `TIMESTAMP_NTZ`).
#[inline]
pub fn write_iso_timestamp(
    w: &mut (impl Write + ?Sized),
    ticks: i64,
    unit: TimeUnit,
    tz: Option<&SparkTimeZone>,
) -> CommonResult<()> {
    let civil = match tz {
        Some(zone) => zone.utc_to_local_civil(ticks, unit)?,
        None => split_ticks_to_civil(ticks, unit).ok_or_else(|| {
            CommonError::invalid(format!("Failed to convert {ticks} to timestamp ({unit:?})"))
        })?,
    };
    write_iso_civil_datetime(w, &civil, ' ').map_err(|e| CommonError::internal(e.to_string()))
}

/// Formats a Spark ISO timestamp (`uuuu-MM-dd HH:mm:ss[.fffffffff]`) as a `String`.
pub fn format_iso_timestamp(
    ticks: i64,
    unit: TimeUnit,
    tz: Option<&SparkTimeZone>,
) -> CommonResult<String> {
    let mut out = String::with_capacity(29);
    write_iso_timestamp(&mut out, ticks, unit, tz)?;
    Ok(out)
}

/// Writes a signed offset suffix (`Z`, `±HH:MM`, or `±HH:MM:SS`) per ISO-8601 / Spark `XXXXX`.
#[inline]
pub fn write_iso_offset_xxxxx(w: &mut (impl Write + ?Sized), offset_secs: i32) -> fmt::Result {
    if offset_secs == 0 {
        return w.write_char('Z');
    }
    let sign = if offset_secs < 0 { '-' } else { '+' };
    let mag = offset_secs.unsigned_abs();
    let hh = mag / 3_600;
    let mm = (mag % 3_600) / 60;
    let ss = mag % 60;
    if ss == 0 {
        write!(w, "{sign}{hh:02}:{mm:02}")
    } else {
        write!(w, "{sign}{hh:02}:{mm:02}:{ss:02}")
    }
}

/// Writes an RFC-3339 / ISO-8601 `T`-separated timestamp (`uuuu-MM-ddTHH:mm:ss[.fffffffff][offset]`)
/// across the full `i64` range.
#[inline]
pub fn write_rfc3339_timestamp(
    w: &mut (impl Write + ?Sized),
    ticks: i64,
    unit: TimeUnit,
    tz: Option<&SparkTimeZone>,
) -> CommonResult<()> {
    match tz {
        Some(zone) => {
            let (civil, offset_secs) = zone.utc_to_local_civil_and_offset(ticks, unit)?;
            write_iso_civil_datetime(w, &civil, 'T')
                .and_then(|()| write_iso_offset_xxxxx(w, offset_secs))
                .map_err(|e| CommonError::internal(e.to_string()))
        }
        None => {
            let civil = split_ticks_to_civil(ticks, unit).ok_or_else(|| {
                CommonError::invalid(format!("Failed to convert {ticks} to timestamp ({unit:?})"))
            })?;
            write_iso_civil_datetime(w, &civil, 'T')
                .map_err(|e| CommonError::internal(e.to_string()))
        }
    }
}
