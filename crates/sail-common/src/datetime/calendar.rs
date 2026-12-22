// SPDX-License-Identifier: Apache-2.0

// [CREDIT]: https://howardhinnant.github.io/date_algorithms.html

use std::fmt::{self, Write};

use arrow::datatypes::{IntervalDayTime, IntervalMonthDayNano, TimeUnit};

use crate::datetime::timezone::{SparkTimeZone, UtcSpan};
use crate::error::{CommonError, CommonResult};

pub const SECONDS_PER_DAY: i64 = 86_400;
pub const MILLIS_PER_SECOND: i64 = 1_000;
pub const MILLIS_PER_DAY: i64 = 86_400_000;
pub const MICROS_PER_MILLI: i64 = 1_000;
pub const MICROS_PER_SECOND: i64 = 1_000_000;
pub const MICROS_PER_MINUTE: i64 = 60_000_000;
pub const MICROS_PER_HOUR: i64 = 3_600_000_000;
pub const MICROS_PER_DAY: i64 = 86_400_000_000;
pub const NANOS_PER_MICRO: i64 = 1_000;
pub const NANOS_PER_MILLI: i64 = 1_000_000;
pub const NANOS_PER_SECOND: i64 = 1_000_000_000;
pub const NANOS_PER_DAY: i64 = 86_400_000_000_000;

/// Maximum absolute offset (`±18:00:00`) accepted by `SET TIME ZONE INTERVAL ...` and `ZoneOffset`.
pub const MAX_TIME_ZONE_OFFSET_MICROS: u64 = (18 * MICROS_PER_HOUR) as u64;

const DAYS_BEFORE_MONTH: [u16; 12] = [0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334];

/// Fast `i64` proleptic Gregorian limit (`±10^12` days ≈ `±2.7 billion` years, covering 100% of
/// `Date32`, `Date64`, `TimestampMicrosecond`, and `TimestampNanosecond` without `i128` `__divti3`).
const CIVIL_I64_LIMIT: i64 = 1_000_000_000_000;

#[inline]
pub const fn unit_rank(unit: TimeUnit) -> u8 {
    match unit {
        TimeUnit::Second => 0,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    }
}

#[inline]
pub const fn ticks_per_second(unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => MILLIS_PER_SECOND,
        TimeUnit::Microsecond => MICROS_PER_SECOND,
        TimeUnit::Nanosecond => NANOS_PER_SECOND,
    }
}

#[inline]
pub const fn ticks_per_day(unit: TimeUnit) -> i64 {
    SECONDS_PER_DAY * ticks_per_second(unit)
}

#[inline]
pub const fn unit_scale_factor(from: TimeUnit, to: TimeUnit) -> i64 {
    match unit_rank(from).abs_diff(unit_rank(to)) {
        0 => 1,
        1 => 1_000,
        2 => 1_000_000,
        _ => 1_000_000_000,
    }
}

/// Thin compatibility wrapper kept for Wave 2/3 callers; prefer [`ticks_per_second`].
#[inline]
pub const fn time_unit_to_multiplier(time_unit: &TimeUnit) -> i64 {
    ticks_per_second(*time_unit)
}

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

impl WideCivilDateTime {
    #[inline]
    pub const fn from_date32(days: i32) -> Self {
        let (year, month, day) = civil_from_days(days as i64);
        Self {
            year,
            month,
            day,
            hour: 0,
            minute: 0,
            second: 0,
            nanosecond: 0,
        }
    }

    #[inline]
    pub const fn from_date64(millis: i64) -> Self {
        let (year, month, day) = civil_from_days(millis.div_euclid(MILLIS_PER_DAY));
        let ms = millis.rem_euclid(MILLIS_PER_DAY);
        let secs = ms / 1_000;
        Self {
            year,
            month,
            day,
            hour: (secs / 3_600) as u8,
            minute: ((secs % 3_600) / 60) as u8,
            second: (secs % 60) as u8,
            nanosecond: ((ms % 1_000) * 1_000_000) as u32,
        }
    }

    #[inline]
    pub fn from_time_ticks(ticks: i64, unit: TimeUnit) -> Option<Self> {
        if !(0..ticks_per_day(unit)).contains(&ticks) {
            return None;
        }
        let tps = ticks_per_second(unit);
        let secs = ticks / tps;
        Some(Self {
            year: 1970,
            month: 1,
            day: 1,
            hour: (secs / 3_600) as u8,
            minute: ((secs % 3_600) / 60) as u8,
            second: (secs % 60) as u8,
            nanosecond: ((ticks % tps) * (NANOS_PER_SECOND / tps)) as u32,
        })
    }

    #[inline]
    pub fn from_ntz_ticks(ticks: i64, unit: TimeUnit) -> Option<Self> {
        split_ticks_to_civil(ticks, unit)
    }

    #[inline]
    pub fn to_date32(self) -> Option<i32> {
        date32_from_civil(self.year, self.month, self.day)
    }

    #[inline]
    pub fn to_time_nanos(self) -> Option<i64> {
        if self.hour >= 24
            || self.minute >= 60
            || self.second >= 60
            || self.nanosecond >= 1_000_000_000
        {
            return None;
        }
        let secs =
            i64::from(self.hour) * 3_600 + i64::from(self.minute) * 60 + i64::from(self.second);
        Some(secs * NANOS_PER_SECOND + i64::from(self.nanosecond))
    }

    #[inline]
    pub fn to_ntz_ticks(self, unit: TimeUnit) -> Option<i64> {
        let time_nanos = self.to_time_nanos()?;
        let ns_per_tick = NANOS_PER_SECOND / ticks_per_second(unit);
        let tod_ticks = time_nanos / ns_per_tick;
        let day_ticks = ticks_per_day(unit);
        if let Some(days) = days_from_civil(self.year, self.month, self.day)
            && let Some(ticks) = days
                .checked_mul(day_ticks)
                .and_then(|d| d.checked_add(tod_ticks))
        {
            return Some(ticks);
        }
        let days = days_from_civil_i128(self.year, self.month, self.day)?;
        let ticks = days
            .checked_mul(i128::from(day_ticks))?
            .checked_add(i128::from(tod_ticks))?;
        i64::try_from(ticks).ok()
    }
}

/// Signed calendar and physical interval delta widened to avoid `i32::MIN`/`i64::MIN` negation overflow.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct IntervalDelta {
    pub months: i64,
    pub days: i64,
    pub sub_day_nanos: i128,
}

impl IntervalDelta {
    #[inline]
    pub const fn new(months: i64, days: i64, sub_day_nanos: i128) -> Self {
        Self {
            months,
            days,
            sub_day_nanos,
        }
    }

    #[inline]
    pub const fn is_zero(self) -> bool {
        self.months == 0 && self.days == 0 && self.sub_day_nanos == 0
    }

    #[inline]
    pub fn negated(self) -> Option<Self> {
        Some(Self {
            months: self.months.checked_neg()?,
            days: self.days.checked_neg()?,
            sub_day_nanos: self.sub_day_nanos.checked_neg()?,
        })
    }

    #[inline]
    pub fn from_day_time(dt: IntervalDayTime, sign: i128) -> Option<Self> {
        let signed_ms = i128::from(dt.milliseconds).checked_mul(sign)?;
        let days = i64::try_from(
            i128::from(dt.days)
                .checked_mul(sign)?
                .checked_add(signed_ms / i128::from(MILLIS_PER_DAY))?,
        )
        .ok()?;
        let rem_ms = signed_ms % i128::from(MILLIS_PER_DAY);
        Some(Self::new(
            0,
            days,
            rem_ms.checked_mul(i128::from(NANOS_PER_MILLI))?,
        ))
    }

    #[inline]
    pub fn from_month_day_nano(mdn: IntervalMonthDayNano, sign: i128) -> Option<Self> {
        let sign_i64 = i64::try_from(sign).ok()?;
        Some(Self::new(
            i64::from(mdn.months).checked_mul(sign_i64)?,
            i64::from(mdn.days).checked_mul(sign_i64)?,
            i128::from(mdn.nanoseconds).checked_mul(sign)?,
        ))
    }

    #[inline]
    pub fn from_duration(ticks: i64, unit: TimeUnit, sign: i128) -> Option<Self> {
        let signed = i128::from(ticks).checked_mul(sign)?;
        let day_ticks = i128::from(ticks_per_day(unit));
        let days = i64::try_from(signed / day_ticks).ok()?;
        let rem = signed % day_ticks;
        let sub_day_nanos =
            rem.checked_mul(i128::from(NANOS_PER_SECOND / ticks_per_second(unit)))?;
        Some(Self::new(0, days, sub_day_nanos))
    }
}

/// Date/timestamp truncation levels matching Spark `trunc` / `date_trunc`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TruncLevel {
    Year,
    Quarter,
    Month,
    Week,
    Day,
    Hour,
    Minute,
    Second,
    Millisecond,
    Microsecond,
}

#[inline]
pub fn trunc_date_days(days: i64, level: TruncLevel) -> Option<i64> {
    match level {
        TruncLevel::Year => days_from_civil(civil_from_days(days).0, 1, 1),
        TruncLevel::Quarter => {
            let (year, month, _) = civil_from_days(days);
            days_from_civil(year, ((month - 1) / 3) * 3 + 1, 1)
        }
        TruncLevel::Month => {
            let (year, month, _) = civil_from_days(days);
            days_from_civil(year, month, 1)
        }
        TruncLevel::Week => days.checked_sub(i64::from(iso_weekday_zero_monday(days))),
        _ => Some(days),
    }
}

#[inline]
pub const fn is_leap_year(year: i64) -> bool {
    year.rem_euclid(4) == 0 && (year.rem_euclid(100) != 0 || year.rem_euclid(400) == 0)
}

#[inline]
pub const fn days_in_month(year: i64, month: u8) -> Option<u8> {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => Some(31),
        4 | 6 | 9 | 11 => Some(30),
        2 => Some(if is_leap_year(year) { 29 } else { 28 }),
        _ => None,
    }
}

#[inline]
pub fn days_from_civil_i128(year: i64, month: u8, day: u8) -> Option<i128> {
    let max_day = days_in_month(year, month)?;
    if day < 1 || day > max_day {
        return None;
    }
    let y = i128::from(year) - i128::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = i128::from(month);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + i128::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

#[inline]
pub fn days_from_civil(year: i64, month: u8, day: u8) -> Option<i64> {
    let max_day = days_in_month(year, month)?;
    if day < 1 || day > max_day {
        return None;
    }
    if (-CIVIL_I64_LIMIT..=CIVIL_I64_LIMIT).contains(&year) {
        let y = year - i64::from(month <= 2);
        let era = y.div_euclid(400);
        let yoe = (y - era * 400) as u64;
        let m_adj = if month > 2 {
            u64::from(month - 3)
        } else {
            u64::from(month + 9)
        };
        let doy = (153 * m_adj + 2) / 5 + u64::from(day) - 1;
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        return Some(era * 146_097 + (doe as i64) - 719_468);
    }
    i64::try_from(days_from_civil_i128(year, month, day)?).ok()
}

#[inline]
pub fn date32_from_civil(year: i64, month: u8, day: u8) -> Option<i32> {
    i32::try_from(days_from_civil(year, month, day)?).ok()
}

#[inline]
const fn civil_from_days_i64_fast(days: i64) -> (i64, u8, u8) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let mut y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    if m <= 2 {
        y += 1;
    }
    (y, m as u8, d as u8)
}

#[inline]
const fn civil_from_shifted_days(z: i128) -> (i128, u8, u8) {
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
    (y, m as u8, d as u8)
}

/// Infallibly converts any `i64` epoch days since `1970-01-01` to proleptic Gregorian `(year, month, day)`.
#[inline]
pub const fn civil_from_days(days: i64) -> (i64, u8, u8) {
    if days >= -CIVIL_I64_LIMIT && days <= CIVIL_I64_LIMIT {
        civil_from_days_i64_fast(days)
    } else {
        let (y, m, d) = civil_from_shifted_days((days as i128) + 719_468);
        (y as i64, m, d)
    }
}

#[inline]
pub fn civil_from_days_i128(days: i128) -> Option<(i64, u8, u8)> {
    let (y, m, d) = civil_from_shifted_days(days.checked_add(719_468)?);
    Some((i64::try_from(y).ok()?, m, d))
}

#[inline]
pub fn day_of_year(year: i64, month: u8, day: u8) -> Option<u16> {
    let max_day = days_in_month(year, month)?;
    if day < 1 || day > max_day {
        return None;
    }
    let base = *DAYS_BEFORE_MONTH.get(usize::from(month - 1))?;
    Some(base + u16::from(month > 2 && is_leap_year(year)) + u16::from(day))
}

/// Returns ISO weekday (`0 = Monday .. 6 = Sunday`) for epoch `days` (`1970-01-01` = Thursday = `3`).
#[inline]
pub const fn iso_weekday_zero_monday(days: i64) -> u8 {
    (days.rem_euclid(7) + 3).rem_euclid(7) as u8
}

/// Returns ISO-8601 `(iso_week_year, iso_week)` (`1..=53`) for proleptic Gregorian epoch `days` in $O(1)$.
#[inline]
pub fn iso_week_of_year(days: i64) -> Option<(i64, u8)> {
    let dow_mon0 = i64::from(iso_weekday_zero_monday(days));
    let thursday_days = days.checked_add(3 - dow_mon0)?;
    let (iso_year, tm, td) = civil_from_days(thursday_days);
    let doy_thursday = day_of_year(iso_year, tm, td)?;
    Some((iso_year, u8::try_from((doy_thursday - 1) / 7 + 1).ok()?))
}

#[inline]
pub fn last_sunday_of_month(year: i64, month: u8) -> Option<i64> {
    let last_day = days_from_civil(year, month, days_in_month(year, month)?)?;
    last_day.checked_sub((last_day.rem_euclid(7) + 4).rem_euclid(7))
}

#[inline]
pub fn add_months_civil(year: i64, month: u8, day: u8, delta_months: i64) -> Option<(i64, u8, u8)> {
    let max_day = days_in_month(year, month)?;
    if day < 1 || day > max_day {
        return None;
    }
    let (ny, nm) = if let Some(total) = year
        .checked_mul(12)
        .and_then(|y| y.checked_add(i64::from(month - 1)))
        .and_then(|y| y.checked_add(delta_months))
    {
        (total.div_euclid(12), (total.rem_euclid(12) + 1) as u8)
    } else {
        let total = i128::from(year)
            .checked_mul(12)?
            .checked_add(i128::from(month - 1))?
            .checked_add(i128::from(delta_months))?;
        (
            i64::try_from(total.div_euclid(12)).ok()?,
            (total.rem_euclid(12) + 1) as u8,
        )
    };
    Some((ny, nm, day.min(days_in_month(ny, nm)?)))
}

#[inline]
pub fn date32_add_months(days: i32, delta_months: i64) -> Option<i32> {
    let (y, m, d) = civil_from_days(i64::from(days));
    let (ny, nm, nd) = add_months_civil(y, m, d, delta_months)?;
    date32_from_civil(ny, nm, nd)
}

#[inline]
pub fn date32_add_days(days: i32, delta_days: i64) -> Option<i32> {
    i64::from(days)
        .checked_add(delta_days)
        .and_then(|d| i32::try_from(d).ok())
}

#[inline]
pub fn civil_to_micros_i64(
    year: i64,
    month: u8,
    day: u8,
    hour: u8,
    minute: u8,
    second: u8,
    micros: u32,
) -> Option<i64> {
    if hour >= 24 || minute >= 60 || second >= 60 || micros >= 1_000_000 {
        return None;
    }
    let days = days_from_civil(year, month, day)?;
    let sod = (i64::from(hour) * 3_600 + i64::from(minute) * 60 + i64::from(second))
        * MICROS_PER_SECOND
        + i64::from(micros);
    days.checked_mul(MICROS_PER_DAY)?.checked_add(sod)
}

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
    let sod = (i128::from(hour) * 3_600 + i128::from(minute) * 60 + i128::from(second)) * 1_000_000
        + i128::from(micros);
    days.checked_mul(i128::from(MICROS_PER_DAY))?
        .checked_add(sod)
}

#[inline]
pub fn split_ticks_i128_to_civil(ticks: i128, unit: TimeUnit) -> Option<WideCivilDateTime> {
    let day_ticks = i128::from(ticks_per_day(unit));
    let tps = i128::from(ticks_per_second(unit));
    let rem = ticks.rem_euclid(day_ticks);
    let sec = (rem / tps) as i64;
    let (year, month, day) = civil_from_days_i128(ticks.div_euclid(day_ticks))?;
    Some(WideCivilDateTime {
        year,
        month,
        day,
        hour: (sec / 3_600) as u8,
        minute: ((sec % 3_600) / 60) as u8,
        second: (sec % 60) as u8,
        nanosecond: ((rem % tps) * i128::from(NANOS_PER_SECOND / ticks_per_second(unit))) as u32,
    })
}

#[inline]
pub fn split_ticks_to_civil(ticks: i64, unit: TimeUnit) -> Option<WideCivilDateTime> {
    let day_ticks = ticks_per_day(unit);
    let tps = ticks_per_second(unit);
    let days = ticks.div_euclid(day_ticks);
    let rem = ticks.rem_euclid(day_ticks);
    let sec = rem / tps;
    let (year, month, day) = civil_from_days(days);
    Some(WideCivilDateTime {
        year,
        month,
        day,
        hour: (sec / 3_600) as u8,
        minute: ((sec % 3_600) / 60) as u8,
        second: (sec % 60) as u8,
        nanosecond: ((rem % tps) * (NANOS_PER_SECOND / tps)) as u32,
    })
}

// ---------------------------------------------------------------------------
// Stack-ASCII ISO-8601 formatters (fast path for years 0..=9999)
// ---------------------------------------------------------------------------

#[inline]
const fn ascii_digit(v: u8) -> u8 {
    b'0' + v
}

#[inline]
fn write_fraction_into(buf: &mut [u8], nanos: u32) -> usize {
    let mut v = nanos % 1_000_000_000;
    if v == 0 {
        return 0;
    }
    let mut digits = [b'0'; 9];
    for slot in digits.iter_mut().rev() {
        *slot = b'0' + (v % 10) as u8;
        v /= 10;
    }
    let trimmed = digits
        .iter()
        .rposition(|&b| b != b'0')
        .map_or(0, |last| last + 1);
    if trimmed == 0 {
        return 0;
    }
    let Some(dot) = buf.first_mut() else {
        return 0;
    };
    *dot = b'.';
    if let (Some(dst), Some(src)) = (buf.get_mut(1..1 + trimmed), digits.get(..trimmed)) {
        dst.copy_from_slice(src);
        1 + trimmed
    } else {
        0
    }
}

/// Writes a proleptic Gregorian ISO-8601 date (`uuuu-MM-dd` with `SignStyle::EXCEEDS_PAD` width 4).
#[inline]
pub fn write_iso_date(w: &mut (impl Write + ?Sized), year: i64, month: u8, day: u8) -> fmt::Result {
    if (0..=9_999).contains(&year) && month < 100 && day < 100 {
        let y = year as u32;
        let buf = [
            ascii_digit((y / 1_000) as u8),
            ascii_digit(((y / 100) % 10) as u8),
            ascii_digit(((y / 10) % 10) as u8),
            ascii_digit((y % 10) as u8),
            b'-',
            ascii_digit(month / 10),
            ascii_digit(month % 10),
            b'-',
            ascii_digit(day / 10),
            ascii_digit(day % 10),
        ];
        if let Ok(s) = core::str::from_utf8(&buf) {
            return w.write_str(s);
        }
    }
    if year >= 10_000 {
        write!(w, "+{year}-{month:02}-{day:02}")
    } else if year >= -9_999 {
        write!(w, "-{:04}-{month:02}-{day:02}", -year)
    } else {
        write!(w, "-{}-{month:02}-{day:02}", year.unsigned_abs())
    }
}

/// Writes minimal trailing-zero-stripped fractional seconds (`""` or `".fff..."` up to 9 digits).
#[inline]
pub(crate) fn write_iso_fraction(w: &mut (impl Write + ?Sized), nanos: u32) -> fmt::Result {
    let mut buf = [0u8; 10];
    let len = write_fraction_into(&mut buf, nanos);
    if len > 0
        && let Some(slice) = buf.get(..len)
        && let Ok(s) = core::str::from_utf8(slice)
    {
        w.write_str(s)?;
    }
    Ok(())
}

#[inline]
pub(crate) fn write_iso_wall_time(
    w: &mut (impl Write + ?Sized),
    hour: u8,
    minute: u8,
    second: u8,
    nanosecond: u32,
) -> fmt::Result {
    if hour < 100 && minute < 100 && second < 100 {
        let mut buf = [
            ascii_digit(hour / 10),
            ascii_digit(hour % 10),
            b':',
            ascii_digit(minute / 10),
            ascii_digit(minute % 10),
            b':',
            ascii_digit(second / 10),
            ascii_digit(second % 10),
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
        ];
        let frac_len = buf
            .get_mut(8..)
            .map_or(0, |tail| write_fraction_into(tail, nanosecond));
        if let Some(slice) = buf.get(..8 + frac_len)
            && let Ok(s) = core::str::from_utf8(slice)
        {
            return w.write_str(s);
        }
    }
    write!(w, "{hour:02}:{minute:02}:{second:02}")?;
    write_iso_fraction(w, nanosecond)
}

#[inline]
pub fn write_iso_civil_datetime(
    w: &mut (impl Write + ?Sized),
    dt: &WideCivilDateTime,
    sep: char,
) -> fmt::Result {
    if (0..=9_999).contains(&dt.year)
        && sep.is_ascii()
        && dt.month < 100
        && dt.day < 100
        && dt.hour < 100
        && dt.minute < 100
        && dt.second < 100
    {
        let y = dt.year as u32;
        let mut buf = [
            ascii_digit((y / 1_000) as u8),
            ascii_digit(((y / 100) % 10) as u8),
            ascii_digit(((y / 10) % 10) as u8),
            ascii_digit((y % 10) as u8),
            b'-',
            ascii_digit(dt.month / 10),
            ascii_digit(dt.month % 10),
            b'-',
            ascii_digit(dt.day / 10),
            ascii_digit(dt.day % 10),
            sep as u8,
            ascii_digit(dt.hour / 10),
            ascii_digit(dt.hour % 10),
            b':',
            ascii_digit(dt.minute / 10),
            ascii_digit(dt.minute % 10),
            b':',
            ascii_digit(dt.second / 10),
            ascii_digit(dt.second % 10),
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
        ];
        let frac_len = buf
            .get_mut(19..)
            .map_or(0, |tail| write_fraction_into(tail, dt.nanosecond));
        if let Some(slice) = buf.get(..19 + frac_len)
            && let Ok(s) = core::str::from_utf8(slice)
        {
            return w.write_str(s);
        }
    }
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
    let sign = if offset_secs < 0 { b'-' } else { b'+' };
    let mag = offset_secs.unsigned_abs();
    let (hh, mm, ss) = (mag / 3_600, (mag % 3_600) / 60, mag % 60);
    if hh <= 99 {
        let (hh, mm, ss) = (hh as u8, mm as u8, ss as u8);
        let buf = [
            sign,
            ascii_digit(hh / 10),
            ascii_digit(hh % 10),
            b':',
            ascii_digit(mm / 10),
            ascii_digit(mm % 10),
            b':',
            ascii_digit(ss / 10),
            ascii_digit(ss % 10),
        ];
        let len = if ss == 0 { 6 } else { 9 };
        if let Some(slice) = buf.get(..len)
            && let Ok(s) = core::str::from_utf8(slice)
        {
            return w.write_str(s);
        }
    }
    let sign_ch = sign as char;
    if ss == 0 {
        write!(w, "{sign_ch}{hh:02}:{mm:02}")
    } else {
        write!(w, "{sign_ch}{hh:02}:{mm:02}:{ss:02}")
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

/// Writes an unshifted (UTC / `TIMESTAMP_NTZ`) ISO-8601 timestamp using separator `sep`.
#[inline]
pub fn write_iso_timestamp_utc(
    w: &mut (impl Write + ?Sized),
    ticks: i64,
    unit: TimeUnit,
    sep: char,
) -> CommonResult<()> {
    let civil = split_ticks_to_civil(ticks, unit).ok_or_else(|| {
        CommonError::invalid(format!("Failed to convert {ticks} to timestamp ({unit:?})"))
    })?;
    write_iso_civil_datetime(w, &civil, sep).map_err(|e| CommonError::internal(e.to_string()))
}

/// Writes an ISO-8601 timestamp (`' '` separator) using a per-batch `UtcSpan` cache when `tz` is `Some`.
#[inline]
pub fn write_iso_timestamp_with_span(
    w: &mut (impl Write + ?Sized),
    ticks: i64,
    unit: TimeUnit,
    tz: Option<&SparkTimeZone>,
    cached_span: &mut Option<UtcSpan>,
) -> CommonResult<()> {
    let civil = match tz {
        Some(zone) => {
            zone.utc_to_local_civil_and_offset_with_span(ticks, unit, cached_span)?
                .0
        }
        None => split_ticks_to_civil(ticks, unit).ok_or_else(|| {
            CommonError::invalid(format!("Failed to convert {ticks} to timestamp ({unit:?})"))
        })?,
    };
    write_iso_civil_datetime(w, &civil, ' ').map_err(|e| CommonError::internal(e.to_string()))
}

/// Writes an RFC-3339 timestamp (`YYYY-MM-DDTHH:MM:SS[.fff...]Z|±HH:MM[:SS]`) using `cached_span`.
#[inline]
pub fn write_iso_timestamp_rfc3339_with_span(
    w: &mut (impl Write + ?Sized),
    ticks: i64,
    unit: TimeUnit,
    tz: &SparkTimeZone,
    cached_span: &mut Option<UtcSpan>,
) -> CommonResult<()> {
    let (civil, offset_secs) =
        tz.utc_to_local_civil_and_offset_with_span(ticks, unit, cached_span)?;
    write_iso_civil_datetime(w, &civil, 'T')
        .and_then(|()| write_iso_offset(w, offset_secs, true))
        .map_err(|e| CommonError::internal(e.to_string()))
}

#[inline]
pub fn write_iso_timestamp(
    w: &mut (impl Write + ?Sized),
    ticks: i64,
    unit: TimeUnit,
    tz: Option<&SparkTimeZone>,
) -> CommonResult<()> {
    let mut no_span = None;
    write_iso_timestamp_with_span(w, ticks, unit, tz, &mut no_span)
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
