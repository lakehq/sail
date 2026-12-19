// SPDX-License-Identifier: Apache-2.0

use std::fmt::{Display, Formatter, Write};

use chrono::format::{Item, Numeric, Pad};
use chrono::{DateTime, Timelike, Utc};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::datatypes::{IntervalDayTime, IntervalMonthDayNano, TimeUnit};
use sail_common::datetime::format_iso::{
    write_iso_date32, write_iso_date64, write_iso_time32_millis, write_iso_time32_seconds,
    write_iso_time64_micros, write_iso_time64_nanos, write_iso_timestamp,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::spec::{DayTimeIntervalField, YearMonthIntervalField};

pub struct BinaryFormatter<'a>(pub &'a [u8]);

impl Display for BinaryFormatter<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let Self(value) = self;
        write!(f, "[")?;
        for (i, byte) in value.iter().enumerate() {
            if i > 0 {
                write!(f, " ")?;
            }
            write!(f, "{byte:02X}")?;
        }
        write!(f, "]")?;
        Ok(())
    }
}

/// A formatter for number fractions where trailing zeros are not shown.
/// The decimal point `.` is not shown when the fraction value is zero.
/// The fraction value must have no greater than `N` decimal digits.
struct FractionFormatter<const N: usize>(u32);

impl<const N: usize> Display for FractionFormatter<N> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let Self(value) = self;
        if *value > 0 {
            let value = value.to_string();
            let prefix = value.trim_end_matches('0');
            let padding = N.saturating_sub(value.len());
            f.write_char('.')?;
            for _ in 0..padding {
                f.write_char('0')?;
            }
            f.write_str(prefix)
        } else {
            Ok(())
        }
    }
}

const DATETIME_FORMAT_ITEMS: &[Item<'static>] = &[
    Item::Numeric(Numeric::Year, Pad::Zero),
    Item::Literal("-"),
    Item::Numeric(Numeric::Month, Pad::Zero),
    Item::Literal("-"),
    Item::Numeric(Numeric::Day, Pad::Zero),
    Item::Literal(" "),
    Item::Numeric(Numeric::Hour, Pad::Zero),
    Item::Literal(":"),
    Item::Numeric(Numeric::Minute, Pad::Zero),
    Item::Literal(":"),
    Item::Numeric(Numeric::Second, Pad::Zero),
];

pub struct TimestampFormatter<'a>(pub &'a DateTime<Utc>, pub Option<&'a Tz>);

impl Display for TimestampFormatter<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let &Self(datetime, tz) = self;
        let datetime = if let Some(tz) = tz {
            datetime.with_timezone(tz).naive_local()
        } else {
            datetime.naive_utc()
        };
        let value = datetime.format_with_items(DATETIME_FORMAT_ITEMS.iter());
        let fraction = FractionFormatter::<9>(datetime.nanosecond());
        write!(f, "{value}{fraction}")
    }
}

fn format_timestamp_with_arrow_tz(
    f: &mut Formatter<'_>,
    ticks: i64,
    unit: TimeUnit,
    tz: Option<&Tz>,
) -> std::fmt::Result {
    let spark_tz = match tz {
        Some(t) => Some(SparkTimeZone::parse(&t.to_string()).map_err(|_| std::fmt::Error)?),
        None => None,
    };
    write_iso_timestamp(f, ticks, unit, spark_tz.as_ref()).map_err(|_| std::fmt::Error)
}

pub struct TimestampSecondFormatter<'a>(pub i64, pub Option<&'a Tz>);

impl Display for TimestampSecondFormatter<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        format_timestamp_with_arrow_tz(f, self.0, TimeUnit::Second, self.1)
    }
}

pub struct TimestampMillisecondFormatter<'a>(pub i64, pub Option<&'a Tz>);

impl Display for TimestampMillisecondFormatter<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        format_timestamp_with_arrow_tz(f, self.0, TimeUnit::Millisecond, self.1)
    }
}

pub struct TimestampMicrosecondFormatter<'a>(pub i64, pub Option<&'a Tz>);

impl Display for TimestampMicrosecondFormatter<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        format_timestamp_with_arrow_tz(f, self.0, TimeUnit::Microsecond, self.1)
    }
}

pub struct TimestampNanosecondFormatter<'a>(pub i64, pub Option<&'a Tz>);

impl Display for TimestampNanosecondFormatter<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        format_timestamp_with_arrow_tz(f, self.0, TimeUnit::Nanosecond, self.1)
    }
}

pub struct Date32Formatter(pub i32);

impl Display for Date32Formatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write_iso_date32(f, self.0).map_err(|_| std::fmt::Error)
    }
}

pub struct Date64Formatter(pub i64);

impl Display for Date64Formatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write_iso_date64(f, self.0).map_err(|_| std::fmt::Error)
    }
}

pub struct Time32SecondFormatter(pub i32);

impl Display for Time32SecondFormatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write_iso_time32_seconds(f, self.0).map_err(|_| std::fmt::Error)
    }
}

pub struct Time32MillisecondFormatter(pub i32);

impl Display for Time32MillisecondFormatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write_iso_time32_millis(f, self.0).map_err(|_| std::fmt::Error)
    }
}

pub struct Time64MicrosecondFormatter(pub i64);

impl Display for Time64MicrosecondFormatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write_iso_time64_micros(f, self.0).map_err(|_| std::fmt::Error)
    }
}

pub struct Time64NanosecondFormatter(pub i64);

impl Display for Time64NanosecondFormatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write_iso_time64_nanos(f, self.0).map_err(|_| std::fmt::Error)
    }
}

pub struct IntervalYearMonthFormatter(pub i32);

impl Display for IntervalYearMonthFormatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        SparkYearMonthIntervalFormatter(
            self.0,
            YearMonthIntervalField::Year,
            YearMonthIntervalField::Month,
        )
        .fmt(f)
    }
}

pub struct SparkYearMonthIntervalFormatter(
    pub i32,
    pub YearMonthIntervalField,
    pub YearMonthIntervalField,
);

impl Display for SparkYearMonthIntervalFormatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let Self(value, start, end) = *self;
        let magnitude = value.unsigned_abs();
        let sign = if value < 0 { "-" } else { "" };
        let body = match (start, end) {
            (YearMonthIntervalField::Year, YearMonthIntervalField::Year) => {
                (magnitude / 12).to_string()
            }
            (YearMonthIntervalField::Year, YearMonthIntervalField::Month) => {
                format!("{}-{}", magnitude / 12, magnitude % 12)
            }
            (YearMonthIntervalField::Month, YearMonthIntervalField::Month) => magnitude.to_string(),
            (YearMonthIntervalField::Month, YearMonthIntervalField::Year) => {
                return Err(std::fmt::Error);
            }
        };
        write_qualified_interval(
            f,
            sign,
            &body,
            year_month_field_name(start),
            year_month_field_name(end),
        )
    }
}

pub struct IntervalDayTimeFormatter(pub IntervalDayTime);

impl Display for IntervalDayTimeFormatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let Self(value) = self;
        let millis = i64::from(value.days) * 86_400_000 + i64::from(value.milliseconds);
        DurationMillisecondFormatter(millis).fmt(f)
    }
}

pub struct IntervalMonthDayNanoFormatter(pub IntervalMonthDayNano);

macro_rules! write_interval_part {
    ($f:expr_2021, $sep:expr_2021, $value:expr_2021, $unit:expr_2021) => {
        if $value != 0 {
            write!($f, "{}{} {}", $sep, $value, $unit)?;
            " "
        } else {
            $sep
        }
    };
}

impl Display for IntervalMonthDayNanoFormatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let Self(value) = self;

        let years = value.months / 12;
        let months = value.months % 12;
        let days = value.days;
        let hours = value.nanoseconds / 3_600_000_000_000;
        let minutes = (value.nanoseconds % 3_600_000_000_000) / 60_000_000_000;
        let seconds = (value.nanoseconds % 60_000_000_000) / 1_000_000_000;
        let nanoseconds = value.nanoseconds % 1_000_000_000;

        let sep = write_interval_part!(f, "", years, "years");
        let sep = write_interval_part!(f, sep, months, "months");
        let sep = write_interval_part!(f, sep, days, "days");
        let sep = write_interval_part!(f, sep, hours, "hours");
        let sep = write_interval_part!(f, sep, minutes, "minutes");
        let sep = if seconds != 0 || nanoseconds != 0 {
            let prepend = if seconds == 0 && nanoseconds < 0 {
                "-"
            } else {
                ""
            };
            let fraction = FractionFormatter::<9>(nanoseconds.unsigned_abs() as u32);
            write!(f, "{sep}{prepend}{seconds}{fraction} seconds")?;
            " "
        } else {
            sep
        };
        if sep.is_empty() {
            write!(f, "0 seconds")?;
        }
        Ok(())
    }
}

pub struct DurationSecondFormatter(pub i64);

impl Display for DurationSecondFormatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let seconds = self.0;
        let days = seconds / 86_400;
        let prepend = if days == 0 && seconds < 0 { "-" } else { "" };
        let hours = ((seconds % 86_400) / 3_600).abs();
        let minutes = ((seconds % 3_600) / 60).abs();
        let seconds = (seconds % 60).abs();
        write!(
            f,
            "INTERVAL '{prepend}{days} {hours:02}:{minutes:02}:{seconds:02}' DAY TO SECOND"
        )
    }
}

pub struct DurationMillisecondFormatter(pub i64);

impl Display for DurationMillisecondFormatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let milliseconds = self.0;
        let days = milliseconds / 86_400_000;
        let prepend = if days == 0 && milliseconds < 0 {
            "-"
        } else {
            ""
        };
        let hours = ((milliseconds % 86_400_000) / 3_600_000).abs();
        let minutes = ((milliseconds % 3_600_000) / 60_000).abs();
        let seconds = ((milliseconds % 60_000) / 1_000).abs();
        let fraction = FractionFormatter::<3>((milliseconds % 1_000).unsigned_abs() as u32);
        write!(
            f,
            "INTERVAL '{prepend}{days} {hours:02}:{minutes:02}:{seconds:02}{fraction}' DAY TO SECOND"
        )
    }
}

pub struct DurationMicrosecondFormatter(pub i64);

impl Display for DurationMicrosecondFormatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        SparkDayTimeIntervalFormatter(
            self.0,
            DayTimeIntervalField::Day,
            DayTimeIntervalField::Second,
        )
        .fmt(f)
    }
}

pub struct SparkDayTimeIntervalFormatter(
    pub i64,
    pub DayTimeIntervalField,
    pub DayTimeIntervalField,
);

impl Display for SparkDayTimeIntervalFormatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        const MICROSECONDS_PER_SECOND: u64 = 1_000_000;
        const MICROSECONDS_PER_MINUTE: u64 = 60 * MICROSECONDS_PER_SECOND;
        const MICROSECONDS_PER_HOUR: u64 = 60 * MICROSECONDS_PER_MINUTE;
        const MICROSECONDS_PER_DAY: u64 = 24 * MICROSECONDS_PER_HOUR;

        let Self(value, start, end) = *self;
        if start > end {
            return Err(std::fmt::Error);
        }
        let mut magnitude = value.unsigned_abs();
        let sign = if value < 0 { "-" } else { "" };
        let leading_unit = match start {
            DayTimeIntervalField::Day => MICROSECONDS_PER_DAY,
            DayTimeIntervalField::Hour => MICROSECONDS_PER_HOUR,
            DayTimeIntervalField::Minute => MICROSECONDS_PER_MINUTE,
            DayTimeIntervalField::Second => MICROSECONDS_PER_SECOND,
        };
        let leading = magnitude / leading_unit;
        magnitude %= leading_unit;
        let mut body = if start == DayTimeIntervalField::Day {
            leading.to_string()
        } else {
            format!("{leading:02}")
        };

        if start < DayTimeIntervalField::Hour && end >= DayTimeIntervalField::Hour {
            write!(body, " {:02}", magnitude / MICROSECONDS_PER_HOUR)?;
            magnitude %= MICROSECONDS_PER_HOUR;
        }
        if start < DayTimeIntervalField::Minute && end >= DayTimeIntervalField::Minute {
            write!(body, ":{:02}", magnitude / MICROSECONDS_PER_MINUTE)?;
            magnitude %= MICROSECONDS_PER_MINUTE;
        }
        if start < DayTimeIntervalField::Second && end == DayTimeIntervalField::Second {
            write!(
                body,
                ":{:02}{}",
                magnitude / MICROSECONDS_PER_SECOND,
                FractionFormatter::<6>((magnitude % MICROSECONDS_PER_SECOND) as u32)
            )?;
        } else if start == DayTimeIntervalField::Second {
            write!(
                body,
                "{}",
                FractionFormatter::<6>((magnitude % MICROSECONDS_PER_SECOND) as u32)
            )?;
        }

        write_qualified_interval(
            f,
            sign,
            &body,
            day_time_field_name(start),
            day_time_field_name(end),
        )
    }
}

fn write_qualified_interval(
    f: &mut Formatter<'_>,
    sign: &str,
    body: &str,
    start: &str,
    end: &str,
) -> std::fmt::Result {
    if start == end {
        write!(f, "INTERVAL '{sign}{body}' {start}")
    } else {
        write!(f, "INTERVAL '{sign}{body}' {start} TO {end}")
    }
}

fn year_month_field_name(field: YearMonthIntervalField) -> &'static str {
    match field {
        YearMonthIntervalField::Year => "YEAR",
        YearMonthIntervalField::Month => "MONTH",
    }
}

fn day_time_field_name(field: DayTimeIntervalField) -> &'static str {
    match field {
        DayTimeIntervalField::Day => "DAY",
        DayTimeIntervalField::Hour => "HOUR",
        DayTimeIntervalField::Minute => "MINUTE",
        DayTimeIntervalField::Second => "SECOND",
    }
}

pub struct DurationNanosecondFormatter(pub i64);

impl Display for DurationNanosecondFormatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let nanoseconds = self.0;
        let days = nanoseconds / 86_400_000_000_000;
        let prepend = if days == 0 && nanoseconds < 0 {
            "-"
        } else {
            ""
        };
        let hours = ((nanoseconds % 86_400_000_000_000) / 3_600_000_000_000).abs();
        let minutes = ((nanoseconds % 3_600_000_000_000) / 60_000_000_000).abs();
        let seconds = ((nanoseconds % 60_000_000_000) / 1_000_000_000).abs();
        let fraction = FractionFormatter::<9>((nanoseconds % 1_000_000_000).unsigned_abs() as u32);
        write!(
            f,
            "INTERVAL '{prepend}{days} {hours:02}:{minutes:02}:{seconds:02}{fraction}' DAY TO SECOND"
        )
    }
}
