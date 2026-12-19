// SPDX-License-Identifier: Apache-2.0

use arrow::datatypes::TimeUnit;

pub const SECONDS_PER_MINUTE: i64 = 60;
pub const SECONDS_PER_HOUR: i64 = 3_600;
pub const SECONDS_PER_DAY: i64 = 86_400;

pub const MILLIS_PER_SECOND: i64 = 1_000;
pub const MILLIS_PER_MINUTE: i64 = 60_000;
pub const MILLIS_PER_HOUR: i64 = 3_600_000;
pub const MILLIS_PER_DAY: i64 = 86_400_000;

pub const MICROS_PER_MILLI: i64 = 1_000;
pub const MICROS_PER_SECOND: i64 = 1_000_000;
pub const MICROS_PER_MINUTE: i64 = 60_000_000;
pub const MICROS_PER_HOUR: i64 = 3_600_000_000;
pub const MICROS_PER_DAY: i64 = 86_400_000_000;

pub const NANOS_PER_MICRO: i64 = 1_000;
pub const NANOS_PER_MILLI: i64 = 1_000_000;
pub const NANOS_PER_SECOND: i64 = 1_000_000_000;
pub const NANOS_PER_MINUTE: i64 = 60_000_000_000;
pub const NANOS_PER_HOUR: i64 = 3_600_000_000_000;
pub const NANOS_PER_DAY: i64 = 86_400_000_000_000;

/// Decomposed wide proleptic Gregorian wall-clock date-time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct WideCivilDateTime {
    pub year: i64,
    pub month: u8,
    pub day: u8,
    pub hour: u8,
    pub minute: u8,
    pub second: u8,
    pub nanosecond: u32,
}

/// Returns whether `year` is a leap year in the ISO-8601 proleptic Gregorian calendar.
#[inline]
pub const fn is_leap_year(year: i64) -> bool {
    year.rem_euclid(4) == 0 && (year.rem_euclid(100) != 0 || year.rem_euclid(400) == 0)
}

/// Returns the number of days in `month` (`1..=12`) for proleptic Gregorian `year`.
#[inline]
pub const fn days_in_month(year: i64, month: u8) -> Option<u8> {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => Some(31),
        4 | 6 | 9 | 11 => Some(30),
        2 => Some(if is_leap_year(year) { 29 } else { 28 }),
        _ => None,
    }
}

/// Converts a proleptic Gregorian `(year, month, day)` to epoch days since `1970-01-01`
/// in `i128`, returning `None` if `month` or `day` is out of range.
#[inline]
pub fn days_from_civil_i128(year: i64, month: u8, day: u8) -> Option<i128> {
    let max_day = days_in_month(year, month)?;
    if day < 1 || day > max_day {
        return None;
    }
    let y = i128::from(year) - if month <= 2 { 1 } else { 0 };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = i128::from(month);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + i128::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

/// Converts a proleptic Gregorian `(year, month, day)` to epoch days since `1970-01-01`.
#[inline]
pub fn days_from_civil(year: i64, month: u8, day: u8) -> Option<i64> {
    i64::try_from(days_from_civil_i128(year, month, day)?).ok()
}

/// Converts a proleptic Gregorian `(year, month, day)` to Arrow `Date32` epoch days.
#[inline]
pub fn date32_from_civil(year: i64, month: u8, day: u8) -> Option<i32> {
    i32::try_from(days_from_civil_i128(year, month, day)?).ok()
}

/// Converts `i128` epoch days since `1970-01-01` to proleptic Gregorian `(year, month, day)`.
#[inline]
pub fn civil_from_days_i128(days: i128) -> Option<(i64, u8, u8)> {
    let z = days.checked_add(719_468)?;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let mut y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    if m <= 2 {
        y += 1;
    }
    Some((
        i64::try_from(y).ok()?,
        u8::try_from(m).ok()?,
        u8::try_from(d).ok()?,
    ))
}

/// Converts epoch days since `1970-01-01` across the full `i64` range to `(year, month, day)`.
#[inline]
pub fn civil_from_days_wide(days: i64) -> Option<(i64, u8, u8)> {
    civil_from_days_i128(i128::from(days))
}

/// Returns 1-based day-of-year (`1..=366`) for a valid `(year, month, day)`.
#[inline]
pub fn day_of_year(year: i64, month: u8, day: u8) -> Option<u16> {
    let d = days_from_civil_i128(year, month, day)?;
    let jan1 = days_from_civil_i128(year, 1, 1)?;
    u16::try_from(d - jan1 + 1).ok()
}

/// Returns ISO weekday (`0 = Monday .. 6 = Sunday`) for epoch `days` (`1970-01-01` = Thursday = `3`).
#[inline]
pub const fn iso_weekday_zero_monday(days: i64) -> u8 {
    (days.rem_euclid(7) + 3).rem_euclid(7) as u8
}

/// Returns epoch days for the last Sunday of `month` (`1..=12`) in `year`.
#[inline]
pub fn last_sunday_of_month(year: i64, month: u8) -> Option<i64> {
    let last_dom = days_in_month(year, month)?;
    let last_day = days_from_civil(year, month, last_dom)?;
    // 1970-01-04 (days = 3) is Sunday => (days + 4).rem_euclid(7) == 0 on Sunday.
    let days_since_sunday = (last_day.rem_euclid(7) + 4).rem_euclid(7);
    last_day.checked_sub(days_since_sunday)
}

/// Adds `delta_months` to `(year, month, day)` with end-of-month clamping.
#[inline]
pub fn add_months_civil(year: i64, month: u8, day: u8, delta_months: i64) -> Option<(i64, u8, u8)> {
    let max_day = days_in_month(year, month)?;
    if day < 1 || day > max_day {
        return None;
    }
    let total_months = i128::from(year)
        .checked_mul(12)?
        .checked_add(i128::from(month - 1))?
        .checked_add(i128::from(delta_months))?;
    let new_year = i64::try_from(total_months.div_euclid(12)).ok()?;
    let new_month = (total_months.rem_euclid(12) + 1) as u8;
    let clamped_day = day.min(days_in_month(new_year, new_month)?);
    Some((new_year, new_month, clamped_day))
}

/// Adds `delta_months` to Arrow `Date32` epoch days with end-of-month clamping.
#[inline]
pub fn date32_add_months(days: i32, delta_months: i64) -> Option<i32> {
    let (y, m, d) = civil_from_days_wide(i64::from(days))?;
    let (ny, nm, nd) = add_months_civil(y, m, d, delta_months)?;
    date32_from_civil(ny, nm, nd)
}

/// Adds `delta_days` to Arrow `Date32` epoch days with checked `i32` bounds.
#[inline]
pub fn date32_add_days(days: i32, delta_days: i64) -> Option<i32> {
    i64::from(days)
        .checked_add(delta_days)
        .and_then(|d| i32::try_from(d).ok())
}

/// Combines `(year, month, day, hour, minute, second, micros)` into `i128` epoch microseconds.
#[inline]
pub fn civil_to_micros_i128(
    year: i64,
    month: u8,
    day: u8,
    hour: u8,
    minute: u8,
    second: u8,
    micros: u32,
) -> Option<i128> {
    if hour >= 24 || minute >= 60 || second >= 60 || micros >= 1_000_000 {
        return None;
    }
    let days = days_from_civil_i128(year, month, day)?;
    let sod_micros = (i128::from(hour) * 3_600 + i128::from(minute) * 60 + i128::from(second))
        * 1_000_000
        + i128::from(micros);
    days.checked_mul(i128::from(MICROS_PER_DAY))?
        .checked_add(sod_micros)
}

/// Splits raw `ticks` in `unit` (`i128` ticks since `1970-01-01T00:00:00`) into `WideCivilDateTime`.
#[inline]
pub fn split_ticks_i128_to_civil(ticks: i128, unit: TimeUnit) -> Option<WideCivilDateTime> {
    let (days, sec_of_day, nanosecond) = match unit {
        TimeUnit::Second => {
            let d = ticks.div_euclid(i128::from(SECONDS_PER_DAY));
            let s = ticks.rem_euclid(i128::from(SECONDS_PER_DAY)) as i64;
            (d, s, 0u32)
        }
        TimeUnit::Millisecond => {
            let d = ticks.div_euclid(i128::from(MILLIS_PER_DAY));
            let ms = ticks.rem_euclid(i128::from(MILLIS_PER_DAY)) as i64;
            (d, ms / 1_000, ((ms % 1_000) * 1_000_000) as u32)
        }
        TimeUnit::Microsecond => {
            let d = ticks.div_euclid(i128::from(MICROS_PER_DAY));
            let us = ticks.rem_euclid(i128::from(MICROS_PER_DAY)) as i64;
            (d, us / 1_000_000, ((us % 1_000_000) * 1_000) as u32)
        }
        TimeUnit::Nanosecond => {
            let d = ticks.div_euclid(i128::from(NANOS_PER_DAY));
            let ns = ticks.rem_euclid(i128::from(NANOS_PER_DAY)) as i64;
            (d, ns / 1_000_000_000, (ns % 1_000_000_000) as u32)
        }
    };
    let (year, month, day) = civil_from_days_i128(days)?;
    let hour = (sec_of_day / 3_600) as u8;
    let minute = ((sec_of_day % 3_600) / 60) as u8;
    let second = (sec_of_day % 60) as u8;
    Some(WideCivilDateTime {
        year,
        month,
        day,
        hour,
        minute,
        second,
        nanosecond,
    })
}

/// Splits raw `i64` `ticks` in `unit` into `WideCivilDateTime`.
#[inline]
pub fn split_ticks_to_civil(ticks: i64, unit: TimeUnit) -> Option<WideCivilDateTime> {
    split_ticks_i128_to_civil(i128::from(ticks), unit)
}
