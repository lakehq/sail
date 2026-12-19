// SPDX-License-Identifier: Apache-2.0

use std::any::Any;
use std::borrow::Cow;

use chrono::{DateTime, Datelike, FixedOffset, NaiveDateTime, Offset, TimeDelta, TimeZone, Utc};
use chrono_tz::GapInfo;
use datafusion::arrow::array::timezone::Tz;
use datafusion_common::{Result, exec_datafusion_err, exec_err};
use sail_common::datetime::timezone::SparkTimeZone;

fn localize_chrono_tz_gap(tz: &chrono_tz::Tz, datetime: &NaiveDateTime) -> Option<DateTime<Utc>> {
    let gap = GapInfo::new(datetime, tz)?;
    let (_, pre_gap_offset) = gap.begin?;
    let pre_secs = i64::from(pre_gap_offset.fix().local_minus_utc());
    let delta = TimeDelta::try_seconds(pre_secs)?;
    datetime.checked_sub_signed(delta).map(|dt| dt.and_utc())
}

fn localize_spark_tz(stz: &SparkTimeZone, datetime: &NaiveDateTime) -> Option<DateTime<Utc>> {
    let local_utc = datetime.and_utc();
    let local_secs = i128::from(local_utc.timestamp());
    let subsec_nanos = local_utc.timestamp_subsec_nanos();
    let local_micros = local_secs * 1_000_000 + i128::from(subsec_nanos / 1_000);
    let utc_micros = stz.local_to_utc_micros_i128(local_micros)?;
    let utc_secs = utc_micros.div_euclid(1_000_000);
    let rem_micros = utc_micros.rem_euclid(1_000_000) as u32;
    let total_nanos = rem_micros * 1_000 + (subsec_nanos % 1_000);
    DateTime::from_timestamp(utc_secs, total_nanos)
}

/// Localize the naive datetime to the time zone matching `java.time.ZonedDateTime.of`:
/// 1. If the datetime maps to a single instant, that instant is returned.
/// 2. If the datetime falls in a fall-back overlap, the earliest instant (`offset_before`) is returned.
/// 3. If the datetime falls in a spring-forward gap, it advances by the gap duration
///    (`local - pre_gap_offset`, via `chrono_tz::GapInfo::new` / `SparkTimeZone`).
pub fn localize_with_fallback<T: TimeZone + 'static>(
    tz: &T,
    datetime: &NaiveDateTime,
) -> Result<DateTime<Utc>> {
    let any_tz = tz as &dyn Any;
    if let Some(stz) = any_tz.downcast_ref::<SparkTimeZone>() {
        return localize_spark_tz(stz, datetime)
            .ok_or_else(|| exec_datafusion_err!("cannot localize datetime: {datetime}"));
    }
    if let Some(x) = tz.from_local_datetime(datetime).earliest() {
        return Ok(x.to_utc());
    }
    if let Some(ctz) = any_tz.downcast_ref::<chrono_tz::Tz>()
        && let Some(dt) = localize_chrono_tz_gap(ctz, datetime)
    {
        return Ok(dt);
    }
    if let Some(atz) = any_tz.downcast_ref::<Tz>() {
        let tz_str = atz.to_string();
        if let Ok(ctz) = tz_str.parse::<chrono_tz::Tz>()
            && let Some(dt) = localize_chrono_tz_gap(&ctz, datetime)
        {
            return Ok(dt);
        }
        if let Ok(stz) = SparkTimeZone::parse(&tz_str)
            && let Some(dt) = localize_spark_tz(&stz, datetime)
        {
            return Ok(dt);
        }
    }
    Err(exec_datafusion_err!("cannot localize datetime: {datetime}"))
}

/// A time zone as Spark accepts it (retained until `M6` migrates remaining callers to [`SparkTimeZone`]).
#[derive(Debug, Clone)]
pub enum SparkZone {
    Fixed(FixedOffset),
    Named(SparkTimeZone),
}

impl SparkZone {
    pub fn parse(value: &str) -> Result<Self> {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            return exec_err!("invalid empty time zone");
        }
        match SparkTimeZone::parse_embedded(trimmed) {
            Ok(SparkTimeZone::FixedOffset(secs)) => Self::fixed(secs),
            Ok(named @ (SparkTimeZone::Iana(_) | SparkTimeZone::SystemV(_))) => {
                Ok(Self::Named(named))
            }
            Err(_) => Err(exec_datafusion_err!("invalid time zone: {trimmed}")),
        }
    }

    fn fixed(seconds: i32) -> Result<Self> {
        FixedOffset::east_opt(seconds)
            .map(Self::Fixed)
            .ok_or_else(|| exec_datafusion_err!("invalid time-zone offset: {seconds}"))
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
        let now = Utc::now();
        let date = match self {
            Self::Fixed(zone) => now.with_timezone(zone).date_naive(),
            Self::Named(zone) => now.with_timezone(zone).date_naive(),
        };
        (i64::from(date.year()), date.month(), date.day())
    }

    #[expect(clippy::too_many_arguments)]
    pub fn to_utc_micros(
        &self,
        _year: i64,
        _month: u32,
        _day: u32,
        _hour: u32,
        _minute: u32,
        _second: u32,
        _micros: u32,
        local_micros: i128,
    ) -> Result<i64> {
        let utc = match self {
            Self::Fixed(offset) => {
                let offset_micros = i128::from(offset.local_minus_utc()) * 1_000_000;
                i64::try_from(local_micros - offset_micros).ok()
            }
            Self::Named(zone) => zone.local_to_utc_micros_i128(local_micros),
        };
        utc.ok_or_else(|| exec_datafusion_err!("timestamp is outside the microsecond range"))
    }
}

/// The zone that a Spark session time zone id resolves to, as `ZoneId.of(id, SHORT_IDS)` resolves
/// it: `IST` becomes `Asia/Kolkata` and `GMT+8` becomes `+08:00`.
pub fn resolve_spark_timezone(value: &str) -> Cow<'_, str> {
    if value != "ROC" && value.parse::<Tz>().is_ok() {
        return Cow::Borrowed(value);
    }
    match SparkTimeZone::parse(value) {
        Ok(SparkTimeZone::FixedOffset(secs)) if secs % 60 == 0 => {
            if let Some(offset) = FixedOffset::east_opt(secs) {
                Cow::Owned(offset.to_string())
            } else {
                Cow::Borrowed(value)
            }
        }
        Ok(SparkTimeZone::Iana(tz)) => Cow::Borrowed(tz.name()),
        Ok(SparkTimeZone::FixedOffset(_) | SparkTimeZone::SystemV(_)) | Err(_) => {
            Cow::Borrowed(value)
        }
    }
}

/// The Arrow time zone label of a Spark session time zone (retained in `M1`, deleted in `M2`).
pub fn arrow_timezone_label(value: &str) -> Cow<'_, str> {
    match SparkTimeZone::parse(value) {
        Ok(tz) => tz.pyarrow_tz_label(value).unwrap_or(Cow::Borrowed("UTC")),
        Err(_) => Cow::Borrowed(value),
    }
}
