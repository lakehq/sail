// SPDX-License-Identifier: Apache-2.0

use arrow::datatypes::{IntervalDayTime, IntervalMonthDayNano, TimeUnit};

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
        let days = days_from_civil_i128(self.year, self.month, self.day)?;
        let ns_per_tick = NANOS_PER_SECOND / ticks_per_second(unit);
        let ticks = days
            .checked_mul(i128::from(ticks_per_day(unit)))?
            .checked_add(i128::from(time_nanos / ns_per_tick))?;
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
    Millennium,
    Century,
    Decade,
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
pub fn trunc_date_days(days: i32, level: TruncLevel) -> Option<i32> {
    let (year, month, _) = civil_from_days(i64::from(days));
    match level {
        TruncLevel::Year => date32_from_civil(year, 1, 1),
        TruncLevel::Quarter => date32_from_civil(year, ((month - 1) / 3) * 3 + 1, 1),
        TruncLevel::Month => date32_from_civil(year, month, 1),
        TruncLevel::Week => {
            date32_add_days(days, -i64::from(iso_weekday_zero_monday(i64::from(days))))
        }
        TruncLevel::Decade => date32_from_civil(year.div_euclid(10).checked_mul(10)?, 1, 1),
        TruncLevel::Century => date32_from_civil(
            year.checked_sub(1)?
                .div_euclid(100)
                .checked_mul(100)?
                .checked_add(1)?,
            1,
            1,
        ),
        TruncLevel::Millennium => date32_from_civil(
            year.checked_sub(1)?
                .div_euclid(1_000)
                .checked_mul(1_000)?
                .checked_add(1)?,
            1,
            1,
        ),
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
    i64::try_from(days_from_civil_i128(year, month, day)?).ok()
}

#[inline]
pub fn date32_from_civil(year: i64, month: u8, day: u8) -> Option<i32> {
    i32::try_from(days_from_civil_i128(year, month, day)?).ok()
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
    let (y, m, d) = civil_from_shifted_days((days as i128) + 719_468);
    (y as i64, m, d)
}

#[inline]
pub fn civil_from_days_i128(days: i128) -> Option<(i64, u8, u8)> {
    let (y, m, d) = civil_from_shifted_days(days.checked_add(719_468)?);
    Some((i64::try_from(y).ok()?, m, d))
}

/// Transitional compatibility wrapper around infallible [`civil_from_days`].
#[inline]
pub const fn civil_from_days_wide(days: i64) -> Option<(i64, u8, u8)> {
    Some(civil_from_days(days))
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

#[inline]
pub fn iso_week_of_year(year: i64, month: u8, day: u8) -> Option<u8> {
    let doy = i32::from(day_of_year(year, month, day)?);
    let dow = i32::from(iso_weekday_zero_monday(days_from_civil(year, month, day)?)) + 1;
    let raw = (doy - dow + 10) / 7;
    if raw < 1 {
        iso_week_of_year(year.checked_sub(1)?, 12, 31)
    } else if raw > 52 {
        let dec31_dow = iso_weekday_zero_monday(days_from_civil(year, 12, 31)?) + 1;
        Some(if dec31_dow < 4 { 1 } else { 53 })
    } else {
        Some(raw as u8)
    }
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
    let total = i128::from(year)
        .checked_mul(12)?
        .checked_add(i128::from(month - 1))?
        .checked_add(i128::from(delta_months))?;
    let ny = i64::try_from(total.div_euclid(12)).ok()?;
    let nm = (total.rem_euclid(12) + 1) as u8;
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
pub fn date64_add_months(millis: i64, delta_months: i64) -> Option<i64> {
    let (y, m, d) = civil_from_days(millis.div_euclid(MILLIS_PER_DAY));
    let (ny, nm, nd) = add_months_civil(y, m, d, delta_months)?;
    let total = days_from_civil_i128(ny, nm, nd)?
        .checked_mul(i128::from(MILLIS_PER_DAY))?
        .checked_add(i128::from(millis.rem_euclid(MILLIS_PER_DAY)))?;
    i64::try_from(total).ok()
}

#[inline]
pub fn date64_add_days(millis: i64, delta_days: i64) -> Option<i64> {
    i64::try_from(
        i128::from(millis)
            .checked_add(i128::from(delta_days).checked_mul(i128::from(MILLIS_PER_DAY))?)?,
    )
    .ok()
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
    split_ticks_i128_to_civil(i128::from(ticks), unit)
}
