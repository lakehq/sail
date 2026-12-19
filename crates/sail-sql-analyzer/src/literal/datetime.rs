// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;

use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use sail_common::datetime::calendar::{civil_from_days_wide, days_from_civil};
use sail_common::datetime::parse::{
    parse_date_string, parse_time_nanoseconds, parse_timestamp_string_nanos,
};

use crate::error::{SqlError, SqlResult};

#[derive(Debug, Clone)]
pub struct DateValue {
    pub year: i32,
    pub month: u8,
    pub day: u8,
}

impl TryFrom<DateValue> for NaiveDate {
    type Error = SqlError;

    fn try_from(value: DateValue) -> SqlResult<Self> {
        NaiveDate::from_ymd_opt(value.year, u32::from(value.month), u32::from(value.day))
            .ok_or_else(|| SqlError::invalid(format!("{value:?}")))
    }
}

#[derive(Debug, Clone, Default)]
pub struct TimeValue {
    pub hour: u8,
    pub minute: u8,
    pub second: u8,
    pub nanoseconds: u32,
}

impl TryFrom<TimeValue> for NaiveTime {
    type Error = SqlError;

    fn try_from(value: TimeValue) -> SqlResult<Self> {
        NaiveTime::from_hms_nano_opt(
            u32::from(value.hour),
            u32::from(value.minute),
            u32::from(value.second),
            value.nanoseconds,
        )
        .ok_or_else(|| SqlError::invalid(format!("{value:?}")))
    }
}

#[derive(Debug, Clone)]
pub struct TimestampValue<'a> {
    pub date: DateValue,
    pub time: TimeValue,
    pub timezone: &'a str,
}

impl<'a> TimestampValue<'a> {
    pub fn into_naive(self) -> SqlResult<(NaiveDateTime, &'a str)> {
        let Self {
            date,
            time,
            timezone,
        } = self;

        let date = NaiveDate::try_from(date)?;
        let time = NaiveTime::try_from(time)?;
        Ok((date.and_time(time), timezone))
    }
}

pub fn parse_date_value(s: &str) -> SqlResult<DateValue> {
    let invalid = || SqlError::invalid(format!("invalid date: {s}"));
    let days = parse_date_string(s).ok_or_else(invalid)?;
    let (year, month, day) = civil_from_days_wide(i64::from(days)).ok_or_else(invalid)?;
    let year = i32::try_from(year).map_err(|_| invalid())?;
    Ok(DateValue { year, month, day })
}

pub fn parse_time_value(s: &str) -> SqlResult<TimeValue> {
    let invalid = || SqlError::invalid(format!("invalid time: {s}"));
    let nanos = parse_time_nanoseconds(s).ok_or_else(invalid)?;
    let total_secs = nanos.div_euclid(1_000_000_000);
    let subsec_nanos = nanos.rem_euclid(1_000_000_000);
    let hour = u8::try_from(total_secs / 3_600).map_err(|_| invalid())?;
    let minute = u8::try_from((total_secs / 60) % 60).map_err(|_| invalid())?;
    let second = u8::try_from(total_secs % 60).map_err(|_| invalid())?;
    let nanoseconds = u32::try_from(subsec_nanos).map_err(|_| invalid())?;
    if hour >= 24 {
        return Err(invalid());
    }
    Ok(TimeValue {
        hour,
        minute,
        second,
        nanoseconds,
    })
}

pub fn parse_timestamp_value<'a>(s: &'a str) -> SqlResult<TimestampValue<'a>> {
    let invalid = || SqlError::invalid(format!("invalid timestamp: {s}"));
    let (parsed, sub_micro_nanos) = parse_timestamp_string_nanos(s).ok_or_else(invalid)?;
    if parsed.just_time {
        return Err(invalid());
    }
    let [
        raw_year,
        raw_month,
        raw_day,
        raw_hour,
        raw_minute,
        raw_second,
        raw_micros,
        ..,
    ] = parsed.segments;
    let month = u8::try_from(raw_month).map_err(|_| invalid())?;
    let day = u8::try_from(raw_day).map_err(|_| invalid())?;
    if days_from_civil(raw_year, month, day).is_none() {
        return Err(invalid());
    }
    let year = i32::try_from(raw_year).map_err(|_| invalid())?;
    if !(0..24).contains(&raw_hour)
        || !(0..60).contains(&raw_minute)
        || !(0..60).contains(&raw_second)
        || !(0..1_000_000).contains(&raw_micros)
        || sub_micro_nanos >= 1_000
    {
        return Err(invalid());
    }
    let hour = u8::try_from(raw_hour).map_err(|_| invalid())?;
    let minute = u8::try_from(raw_minute).map_err(|_| invalid())?;
    let second = u8::try_from(raw_second).map_err(|_| invalid())?;
    let nanoseconds =
        u32::try_from(raw_micros * 1_000 + i64::from(sub_micro_nanos)).map_err(|_| invalid())?;

    let raw_tz: &'a str = match parsed.timezone {
        Some(Cow::Borrowed(tz)) => tz,
        Some(Cow::Owned(_)) => return Err(invalid()),
        None => "",
    };
    let trimmed_tz = raw_tz.trim_matches(' ');
    let timezone = if trimmed_tz.eq_ignore_ascii_case("Z") {
        "UTC"
    } else if trimmed_tz.starts_with("UTC+") || trimmed_tz.starts_with("UTC-") {
        trimmed_tz.get(3..).unwrap_or(trimmed_tz)
    } else {
        trimmed_tz
    };

    Ok(TimestampValue {
        date: DateValue { year, month, day },
        time: TimeValue {
            hour,
            minute,
            second,
            nanoseconds,
        },
        timezone,
    })
}
