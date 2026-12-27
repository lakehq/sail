// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::fmt::{Display, Formatter};

use chrono::{
    DateTime, Datelike, Days, FixedOffset, MappedLocalTime, NaiveDate, NaiveDateTime, Offset,
    TimeZone, Utc,
};
use datafusion::arrow::datatypes::TimeUnit;
use datafusion_common::{Result, exec_datafusion_err};
use sail_common::datetime::timezone::SparkTimeZone;

/// Localize the naive datetime to the time zone.
/// 1. If the datatime is mapped to exactly one datetime in the time zone, the local datetime
///    is returned.
/// 1. If the datetime is ambiguous in the time zone, the earliest local datetime is returned.
/// 1. If the datetime is invalid in the time zone, the next valid local datetime is returned.
pub fn localize_with_fallback<Tz: TimeZone>(
    tz: &Tz,
    datetime: &NaiveDateTime,
) -> Result<DateTime<Utc>> {
    let localize = |x: &NaiveDateTime| tz.from_local_datetime(x).map(|x| x.to_utc());
    match localize(datetime).earliest() {
        Some(x) => Ok(x),
        None => datetime
            .checked_sub_days(Days::new(1))
            .and_then(|x| localize(&x).earliest())
            .and_then(|x| x.checked_add_days(Days::new(1)))
            .ok_or_else(|| exec_datafusion_err!("cannot localize datetime: {datetime}")),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SparkZoneOffset {
    tz: SparkTimeZone,
    fixed: FixedOffset,
}

impl Offset for SparkZoneOffset {
    fn fix(&self) -> FixedOffset {
        self.fixed
    }
}

impl Display for SparkZoneOffset {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Display::fmt(&self.fixed, f)
    }
}

/// Named or DST-observing Spark time zone (IANA region or `SystemV/*DT` rule) backed by
/// [`SparkTimeZone`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SparkNamedZone(SparkTimeZone);

impl TimeZone for SparkNamedZone {
    type Offset = SparkZoneOffset;

    fn from_offset(offset: &Self::Offset) -> Self {
        Self(offset.tz)
    }

    fn offset_from_local_date(&self, local: &NaiveDate) -> MappedLocalTime<Self::Offset> {
        match local.and_hms_opt(0, 0, 0) {
            Some(dt) => self.offset_from_local_datetime(&dt),
            None => MappedLocalTime::None,
        }
    }

    fn offset_from_local_datetime(&self, local: &NaiveDateTime) -> MappedLocalTime<Self::Offset> {
        match self.0 {
            SparkTimeZone::FixedOffset(secs) => match FixedOffset::east_opt(secs) {
                Some(fixed) => MappedLocalTime::Single(SparkZoneOffset { tz: self.0, fixed }),
                None => MappedLocalTime::None,
            },
            SparkTimeZone::Iana(tz) => {
                tz.offset_from_local_datetime(local)
                    .map(|off| SparkZoneOffset {
                        tz: self.0,
                        fixed: off.fix(),
                    })
            }
            SparkTimeZone::SystemV(std_secs) => {
                let dst_secs = std_secs.saturating_add(3_600);
                let (Some(std_fixed), Some(dst_fixed)) = (
                    FixedOffset::east_opt(std_secs),
                    FixedOffset::east_opt(dst_secs),
                ) else {
                    return MappedLocalTime::None;
                };
                let local_secs = local.and_utc().timestamp();
                let u_dst = local_secs.saturating_sub(i64::from(dst_secs));
                let u_std = local_secs.saturating_sub(i64::from(std_secs));
                let valid_dst =
                    self.0.offset_secs_at_utc_ticks(u_dst, TimeUnit::Second) == dst_secs;
                let valid_std =
                    self.0.offset_secs_at_utc_ticks(u_std, TimeUnit::Second) == std_secs;
                let dst_off = SparkZoneOffset {
                    tz: self.0,
                    fixed: dst_fixed,
                };
                let std_off = SparkZoneOffset {
                    tz: self.0,
                    fixed: std_fixed,
                };
                match (valid_dst, valid_std) {
                    (true, true) => MappedLocalTime::Ambiguous(dst_off, std_off),
                    (true, false) => MappedLocalTime::Single(dst_off),
                    (false, true) => MappedLocalTime::Single(std_off),
                    (false, false) => MappedLocalTime::None,
                }
            }
        }
    }

    fn offset_from_utc_date(&self, utc: &NaiveDate) -> Self::Offset {
        let secs = utc.and_hms_opt(0, 0, 0).map_or(0, |dt| {
            self.0
                .offset_secs_at_utc_ticks(dt.and_utc().timestamp(), TimeUnit::Second)
        });
        SparkZoneOffset {
            tz: self.0,
            fixed: FixedOffset::east_opt(secs).unwrap_or_else(|| Utc.fix()),
        }
    }

    fn offset_from_utc_datetime(&self, utc: &NaiveDateTime) -> Self::Offset {
        let secs = self
            .0
            .offset_secs_at_utc_ticks(utc.and_utc().timestamp(), TimeUnit::Second);
        SparkZoneOffset {
            tz: self.0,
            fixed: FixedOffset::east_opt(secs).unwrap_or_else(|| Utc.fix()),
        }
    }
}

/// A time zone as Spark accepts it, backed by [`SparkTimeZone`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SparkZone {
    Fixed(FixedOffset),
    Named(SparkNamedZone),
}

impl SparkZone {
    pub fn parse(value: &str) -> Result<Self> {
        let trimmed = value.trim();
        let tz = SparkTimeZone::parse(trimmed)
            .map_err(|_| exec_datafusion_err!("invalid time zone: {trimmed}"))?;
        match tz {
            SparkTimeZone::FixedOffset(secs) => FixedOffset::east_opt(secs)
                .map(Self::Fixed)
                .ok_or_else(|| exec_datafusion_err!("invalid time-zone offset: {secs}")),
            SparkTimeZone::Iana(_) | SparkTimeZone::SystemV(_) => {
                Ok(Self::Named(SparkNamedZone(tz)))
            }
        }
    }

    #[inline]
    pub const fn as_spark_time_zone(self) -> SparkTimeZone {
        match self {
            Self::Fixed(offset) => SparkTimeZone::FixedOffset(offset.local_minus_utc()),
            Self::Named(zone) => zone.0,
        }
    }

    pub fn at_utc(&self, instant: &DateTime<Utc>) -> DateTime<FixedOffset> {
        match self {
            Self::Fixed(zone) => instant.with_timezone(zone),
            Self::Named(zone) => instant.with_timezone(zone).fixed_offset(),
        }
    }

    pub fn local_datetime(&self, instant: &DateTime<Utc>) -> Option<NaiveDateTime> {
        instant
            .naive_utc()
            .checked_add_offset(*self.at_utc(instant).offset())
    }

    pub fn current_date(&self) -> (i64, u32, u32) {
        let date = self.at_utc(&Utc::now()).date_naive();
        (i64::from(date.year()), date.month(), date.day())
    }

    #[expect(clippy::too_many_arguments)]
    pub fn to_utc_micros(
        self,
        _year: i64,
        _month: u32,
        _day: u32,
        _hour: u32,
        _minute: u32,
        _second: u32,
        _micros: u32,
        local_micros: i128,
    ) -> Result<i64> {
        self.as_spark_time_zone()
            .local_to_utc_micros_i128(local_micros)
            .ok_or_else(|| exec_datafusion_err!("timestamp is outside the microsecond range"))
    }
}

/// The zone that a Spark session time zone id resolves to, as `ZoneId.of(id, SHORT_IDS)` resolves
/// it: `IST` becomes `Asia/Kolkata` and `GMT+8` becomes `+08:00`. Non-Arrow-representable zones
/// (`SystemV/*DT` and offsets with seconds) and invalid ids stay as they are.
pub fn resolve_spark_timezone(value: &str) -> Cow<'_, str> {
    match SparkTimeZone::parse(value) {
        Ok(tz) => tz.pyarrow_tz_label(value).unwrap_or(Cow::Borrowed(value)),
        Err(_) => Cow::Borrowed(value),
    }
}

/// The Arrow and PyArrow time zone label of a Spark session time zone. Zones that Arrow or
/// PyArrow cannot represent directly (`SystemV/*DT` and offsets with seconds) are labelled
/// `"UTC"`; unrecognized strings stay as they are so downstream validation reports them.
pub fn arrow_timezone_label(value: &str) -> Cow<'_, str> {
    match SparkTimeZone::parse(value) {
        Ok(tz) => tz.pyarrow_tz_label(value).unwrap_or(Cow::Borrowed("UTC")),
        Err(_) => Cow::Borrowed(value),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arrow_timezone_label_spells_spark_zones_for_arrow() {
        for (spark, arrow) in [
            ("Z", "+00:00"),
            ("UT", "UTC"),
            ("GMT", "UTC"),
            ("GMT+0", "+00:00"),
            ("GMT-0", "+00:00"),
            ("GMT+8", "+08:00"),
            ("GMT+08:00", "+08:00"),
            ("UTC+08:00", "+08:00"),
            ("GMT-03:30", "-03:30"),
            ("PST", "America/Los_Angeles"),
            ("+5:30", "+05:30"),
            ("+0530", "+05:30"),
            ("-08", "-08:00"),
            ("+05:30:00", "+05:30"),
            ("+053000", "+05:30"),
            ("+05:30:45", "UTC"),
            ("+053045", "UTC"),
            ("SystemV/EST5", "-05:00"),
            ("SystemV/EST5EDT", "UTC"),
            ("SystemV/PST8PDT", "UTC"),
            ("Mars/Olympus", "Mars/Olympus"),
            ("UTC", "UTC"),
            ("Asia/Kolkata", "Asia/Kolkata"),
        ] {
            assert_eq!(arrow_timezone_label(spark), arrow, "{spark}");
        }
    }

    #[test]
    fn resolve_spark_timezone_spells_spark_zones_for_arrow() {
        for (spark, resolved) in [
            ("IST", "Asia/Kolkata"),
            ("PST", "America/Los_Angeles"),
            ("GMT+8", "+08:00"),
            ("+5:30", "+05:30"),
            ("+0530", "+05:30"),
            ("-08", "-08:00"),
            ("Z", "+00:00"),
            ("EST", "-05:00"),
            ("SystemV/EST5", "-05:00"),
            ("SystemV/EST5EDT", "SystemV/EST5EDT"),
            ("+05:30:45", "+05:30:45"),
            ("Mars/Olympus", "Mars/Olympus"),
            ("UTC", "UTC"),
            ("Asia/Kolkata", "Asia/Kolkata"),
            (" IST ", " IST "),
        ] {
            assert_eq!(resolve_spark_timezone(spark), resolved, "{spark}");
        }
    }
}
