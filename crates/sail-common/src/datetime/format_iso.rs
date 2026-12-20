// SPDX-License-Identifier: Apache-2.0

use std::fmt::{self, Write};

use arrow::datatypes::TimeUnit;

use crate::datetime::calendar::{
    MILLIS_PER_DAY, NANOS_PER_SECOND, WideCivilDateTime, civil_from_days, split_ticks_to_civil,
    ticks_per_day, ticks_per_second,
};
use crate::datetime::timezone::SparkTimeZone;
use crate::error::{CommonError, CommonResult};

/// Writes a proleptic Gregorian ISO-8601 date (`uuuu-MM-dd` with `SignStyle::EXCEEDS_PAD` width 4).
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

/// Writes minimal trailing-zero-stripped fractional seconds (`""` or `".fff..."` up to 9 digits).
#[inline]
pub fn write_iso_fraction(w: &mut (impl Write + ?Sized), nanos: u32) -> fmt::Result {
    let mut v = nanos % 1_000_000_000;
    if v == 0 {
        return Ok(());
    }
    let mut buf = [b'0'; 9];
    for slot in buf.iter_mut().rev() {
        *slot = b'0' + (v % 10) as u8;
        v /= 10;
    }
    let trimmed = buf
        .iter()
        .rposition(|&b| b != b'0')
        .map_or(0, |last| last + 1);
    if let Some(slice) = buf.get(..trimmed)
        && let Ok(s) = core::str::from_utf8(slice)
    {
        w.write_char('.')?;
        w.write_str(s)?;
    }
    Ok(())
}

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

/// Writes a signed ISO-8601 offset (`Z` or `+00:00`, `±HH:MM`, or `±HH:MM:SS`).
#[inline]
pub fn write_iso_offset(
    w: &mut (impl Write + ?Sized),
    offset_secs: i32,
    zero_as_z: bool,
) -> fmt::Result {
    if offset_secs == 0 && zero_as_z {
        return w.write_char('Z');
    }
    let sign = if offset_secs < 0 { '-' } else { '+' };
    let mag = offset_secs.unsigned_abs();
    let (hh, mm, ss) = (mag / 3_600, (mag % 3_600) / 60, mag % 60);
    if ss == 0 {
        write!(w, "{sign}{hh:02}:{mm:02}")
    } else {
        write!(w, "{sign}{hh:02}:{mm:02}:{ss:02}")
    }
}

#[inline]
pub fn format_iso_date32_infallible(days: i32) -> String {
    let mut out = String::with_capacity(12);
    let (y, m, d) = civil_from_days(i64::from(days));
    let _ = write_iso_date(&mut out, y, m, d);
    out
}

#[inline]
pub fn format_iso_date64_infallible(millis: i64) -> String {
    let mut out = String::with_capacity(12);
    let (y, m, d) = civil_from_days(millis.div_euclid(MILLIS_PER_DAY));
    let _ = write_iso_date(&mut out, y, m, d);
    out
}

/// Writes an Arrow `Time32`/`Time64` value in `unit`, rejecting values outside `[0, 1 day)`.
#[inline]
pub fn write_iso_time(
    w: &mut (impl Write + ?Sized),
    ticks: i64,
    unit: TimeUnit,
) -> CommonResult<()> {
    if !(0..ticks_per_day(unit)).contains(&ticks) {
        let label = match unit {
            TimeUnit::Second => "Time32(Second)",
            TimeUnit::Millisecond => "Time32(Millisecond)",
            TimeUnit::Microsecond => "Time64(Microsecond)",
            TimeUnit::Nanosecond => "Time64(Nanosecond)",
        };
        return Err(CommonError::invalid(format!(
            "Failed to convert {ticks} to temporal for {label}"
        )));
    }
    let tps = ticks_per_second(unit);
    let secs = ticks / tps;
    let nanos = ((ticks % tps) * (NANOS_PER_SECOND / tps)) as u32;
    write_iso_wall_time(
        w,
        (secs / 3_600) as u8,
        ((secs % 3_600) / 60) as u8,
        (secs % 60) as u8,
        nanos,
    )
    .map_err(|e| CommonError::internal(e.to_string()))
}

pub fn format_iso_time(ticks: i64, unit: TimeUnit) -> CommonResult<String> {
    let mut out = String::with_capacity(18);
    write_iso_time(&mut out, ticks, unit)?;
    Ok(out)
}

#[inline]
pub fn write_iso_timestamp_wide(
    w: &mut (impl Write + ?Sized),
    ticks: i64,
    unit: TimeUnit,
    tz: Option<&SparkTimeZone>,
    sep: char,
) -> CommonResult<()> {
    let civil = match tz {
        Some(zone) => zone.utc_to_local_civil(ticks, unit)?,
        None => split_ticks_to_civil(ticks, unit).ok_or_else(|| {
            CommonError::invalid(format!("Failed to convert {ticks} to timestamp ({unit:?})"))
        })?,
    };
    write_iso_civil_datetime(w, &civil, sep).map_err(|e| CommonError::internal(e.to_string()))
}

#[inline]
pub fn write_iso_timestamp(
    w: &mut (impl Write + ?Sized),
    ticks: i64,
    unit: TimeUnit,
    tz: Option<&SparkTimeZone>,
) -> CommonResult<()> {
    write_iso_timestamp_wide(w, ticks, unit, tz, ' ')
}

pub fn format_iso_timestamp(
    ticks: i64,
    unit: TimeUnit,
    tz: Option<&SparkTimeZone>,
) -> CommonResult<String> {
    let mut out = String::with_capacity(29);
    write_iso_timestamp(&mut out, ticks, unit, tz)?;
    Ok(out)
}

// --- Transitional thin wrappers retained for Phases 3–4 callers ---

#[inline]
pub fn write_iso_date32(w: &mut (impl Write + ?Sized), days: i32) -> CommonResult<()> {
    let (y, m, d) = civil_from_days(i64::from(days));
    write_iso_date(w, y, m, d).map_err(|e| CommonError::internal(e.to_string()))
}

#[inline]
pub fn format_iso_date32(days: i32) -> CommonResult<String> {
    Ok(format_iso_date32_infallible(days))
}

#[inline]
pub fn write_iso_date64(w: &mut (impl Write + ?Sized), millis: i64) -> CommonResult<()> {
    let (y, m, d) = civil_from_days(millis.div_euclid(MILLIS_PER_DAY));
    write_iso_date(w, y, m, d).map_err(|e| CommonError::internal(e.to_string()))
}

#[inline]
pub fn format_iso_date64(millis: i64) -> CommonResult<String> {
    Ok(format_iso_date64_infallible(millis))
}

#[inline]
pub fn write_iso_time32_seconds(w: &mut (impl Write + ?Sized), seconds: i32) -> CommonResult<()> {
    write_iso_time(w, i64::from(seconds), TimeUnit::Second)
}

#[inline]
pub fn format_iso_time32_seconds(seconds: i32) -> CommonResult<String> {
    format_iso_time(i64::from(seconds), TimeUnit::Second)
}

#[inline]
pub fn write_iso_time32_millis(w: &mut (impl Write + ?Sized), millis: i32) -> CommonResult<()> {
    write_iso_time(w, i64::from(millis), TimeUnit::Millisecond)
}

#[inline]
pub fn format_iso_time32_millis(millis: i32) -> CommonResult<String> {
    format_iso_time(i64::from(millis), TimeUnit::Millisecond)
}

#[inline]
pub fn write_iso_time64_micros(w: &mut (impl Write + ?Sized), micros: i64) -> CommonResult<()> {
    write_iso_time(w, micros, TimeUnit::Microsecond)
}

#[inline]
pub fn format_iso_time64_micros(micros: i64) -> CommonResult<String> {
    format_iso_time(micros, TimeUnit::Microsecond)
}

#[inline]
pub fn write_iso_time64_nanos(w: &mut (impl Write + ?Sized), nanos: i64) -> CommonResult<()> {
    write_iso_time(w, nanos, TimeUnit::Nanosecond)
}

#[inline]
pub fn format_iso_time64_nanos(nanos: i64) -> CommonResult<String> {
    format_iso_time(nanos, TimeUnit::Nanosecond)
}
