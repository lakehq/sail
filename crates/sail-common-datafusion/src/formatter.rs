// SPDX-License-Identifier: Apache-2.0

use std::fmt::{Display, Formatter, Write};

use chrono::format::{Item, Numeric, Pad};
use chrono::{DateTime, TimeZone, Timelike, Utc};
use datafusion::arrow::array::timezone::Tz;
use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::{
    DataType, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType,
    DurationSecondType, IntervalDayTime, IntervalDayTimeType, IntervalMonthDayNano,
    IntervalMonthDayNanoType, IntervalUnit, IntervalYearMonthType, TimeUnit,
};
use datafusion::arrow::temporal_conversions::{
    time32ms_to_time, time32s_to_time, time64ns_to_time, time64us_to_time,
};
use datafusion_common::arrow::temporal_conversions::{date32_to_datetime, date64_to_datetime};
use datafusion_common::{DataFusionError, Result, exec_datafusion_err};
use sail_common::spec::{DayTimeIntervalField, SparkIntervalMetadata, YearMonthIntervalField};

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
const DATE_FORMAT_ITEMS: &[Item<'static>] = &[
    Item::Numeric(Numeric::Year, Pad::Zero),
    Item::Literal("-"),
    Item::Numeric(Numeric::Month, Pad::Zero),
    Item::Literal("-"),
    Item::Numeric(Numeric::Day, Pad::Zero),
];
const TIME_FORMAT_ITEMS: &[Item<'static>] = &[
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

pub struct TimestampSecondFormatter<'a>(pub i64, pub Option<&'a Tz>);

impl Display for TimestampSecondFormatter<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let Self(seconds, tz) = self;
        match Utc.timestamp_opt(*seconds, 0).earliest() {
            Some(datetime) => TimestampFormatter(&datetime, *tz).fmt(f),
            None => write!(f, "ERROR"),
        }
    }
}

pub struct TimestampMillisecondFormatter<'a>(pub i64, pub Option<&'a Tz>);

impl Display for TimestampMillisecondFormatter<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let Self(milliseconds, tz) = self;
        match Utc.timestamp_millis_opt(*milliseconds).earliest() {
            Some(datetime) => TimestampFormatter(&datetime, *tz).fmt(f),
            None => write!(f, "ERROR"),
        }
    }
}

pub struct TimestampMicrosecondFormatter<'a>(pub i64, pub Option<&'a Tz>);

impl Display for TimestampMicrosecondFormatter<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let Self(microseconds, tz) = self;
        // Convert microseconds to seconds and nanoseconds
        // Use div_euclid/rem_euclid to handle negative values correctly
        let secs = microseconds.div_euclid(1_000_000);
        let nanos = microseconds.rem_euclid(1_000_000) * 1_000; // Convert remaining microseconds to nanoseconds
        let datetime = Utc.timestamp_opt(secs, nanos as u32).earliest();
        match datetime {
            Some(datetime) => TimestampFormatter(&datetime, *tz).fmt(f),
            None => write!(f, "ERROR"),
        }
    }
}

pub struct TimestampNanosecondFormatter<'a>(pub i64, pub Option<&'a Tz>);

impl Display for TimestampNanosecondFormatter<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let Self(nanoseconds, tz) = self;
        let datetime = Utc.timestamp_nanos(*nanoseconds);
        TimestampFormatter(&datetime, *tz).fmt(f)
    }
}

pub struct Date32Formatter(pub i32);

impl Display for Date32Formatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match date32_to_datetime(self.0) {
            Some(datetime) => {
                let value = datetime.format_with_items(DATE_FORMAT_ITEMS.iter());
                write!(f, "{value}")
            }
            None => write!(f, "ERROR"),
        }
    }
}

pub struct Date64Formatter(pub i64);

impl Display for Date64Formatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match date64_to_datetime(self.0) {
            Some(datetime) => {
                let value = datetime.format_with_items(DATE_FORMAT_ITEMS.iter());
                write!(f, "{value}")
            }
            None => write!(f, "ERROR"),
        }
    }
}

pub struct Time32SecondFormatter(pub i32);

impl Display for Time32SecondFormatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match time32s_to_time(self.0) {
            Some(time) => {
                let value = time.format_with_items(TIME_FORMAT_ITEMS.iter());
                write!(f, "{value}")
            }
            None => write!(f, "ERROR"),
        }
    }
}

pub struct Time32MillisecondFormatter(pub i32);

impl Display for Time32MillisecondFormatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match time32ms_to_time(self.0) {
            Some(time) => {
                let value = time.format_with_items(TIME_FORMAT_ITEMS.iter());
                let fraction = FractionFormatter::<3>(time.nanosecond() / 1_000_000);
                write!(f, "{value}{fraction}")
            }
            None => write!(f, "ERROR"),
        }
    }
}

pub struct Time64MicrosecondFormatter(pub i64);

impl Display for Time64MicrosecondFormatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match time64us_to_time(self.0) {
            Some(time) => {
                let value = time.format_with_items(TIME_FORMAT_ITEMS.iter());
                let fraction = FractionFormatter::<6>(time.nanosecond() / 1_000);
                write!(f, "{value}{fraction}")
            }
            None => write!(f, "ERROR"),
        }
    }
}

pub struct Time64NanosecondFormatter(pub i64);

impl Display for Time64NanosecondFormatter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match time64ns_to_time(self.0) {
            Some(time) => {
                let value = time.format_with_items(TIME_FORMAT_ITEMS.iter());
                let fraction = FractionFormatter::<9>(time.nanosecond());
                write!(f, "{value}{fraction}")
            }
            None => write!(f, "ERROR"),
        }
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

/// Writes bytes in Spark's bracketed space-separated uppercase hex format
/// (e.g., `[48 65 6C 6C 6F]`, or `[]` for empty input) without unchecked indexing.
pub fn write_hex_bytes(bytes: &[u8], out: &mut String) {
    out.reserve(bytes.len().saturating_mul(3).saturating_add(2));
    out.push('[');
    for (i, &byte) in bytes.iter().enumerate() {
        if i > 0 {
            out.push(' ');
        }
        let _ = write!(out, "{byte:02X}");
    }
    out.push(']');
}

/// Formats a single non-null `Duration` or `Interval` cell directly into `out`.
///
/// Checks `array.data_type()` FIRST so non-interval columns return `Ok(false)` immediately
/// with zero metadata or allocation overhead.
pub fn write_interval_cell(
    array: &dyn Array,
    index: usize,
    qualifier: Option<SparkIntervalMetadata>,
    out: &mut String,
) -> Result<bool> {
    if !matches!(
        array.data_type(),
        DataType::Duration(_) | DataType::Interval(_)
    ) {
        return Ok(false);
    }
    macro_rules! read_val {
        ($ty:ty) => {{
            let a = array
                .as_primitive_opt::<$ty>()
                .ok_or_else(|| exec_datafusion_err!("expected {} array", stringify!($ty)))?;
            *a.values()
                .get(index)
                .ok_or_else(|| exec_datafusion_err!("interval index {index} out of bounds"))?
        }};
    }
    let fmt_result = match array.data_type() {
        DataType::Duration(TimeUnit::Second) => {
            write!(
                out,
                "{}",
                DurationSecondFormatter(read_val!(DurationSecondType))
            )
        }
        DataType::Duration(TimeUnit::Millisecond) => {
            write!(
                out,
                "{}",
                DurationMillisecondFormatter(read_val!(DurationMillisecondType))
            )
        }
        DataType::Duration(TimeUnit::Microsecond) => {
            let val = read_val!(DurationMicrosecondType);
            match qualifier {
                Some(SparkIntervalMetadata::DayTime {
                    start_field,
                    end_field,
                }) => write!(
                    out,
                    "{}",
                    SparkDayTimeIntervalFormatter(val, start_field, end_field)
                ),
                _ => write!(out, "{}", DurationMicrosecondFormatter(val)),
            }
        }
        DataType::Duration(TimeUnit::Nanosecond) => {
            write!(
                out,
                "{}",
                DurationNanosecondFormatter(read_val!(DurationNanosecondType))
            )
        }
        DataType::Interval(IntervalUnit::YearMonth) => {
            let val = read_val!(IntervalYearMonthType);
            match qualifier {
                Some(SparkIntervalMetadata::YearMonth {
                    start_field,
                    end_field,
                }) => write!(
                    out,
                    "{}",
                    SparkYearMonthIntervalFormatter(val, start_field, end_field)
                ),
                _ => write!(out, "{}", IntervalYearMonthFormatter(val)),
            }
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            write!(
                out,
                "{}",
                IntervalDayTimeFormatter(read_val!(IntervalDayTimeType))
            )
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            write!(
                out,
                "{}",
                IntervalMonthDayNanoFormatter(read_val!(IntervalMonthDayNanoType))
            )
        }
        _ => return Ok(false),
    };
    fmt_result
        .map_err(|e| DataFusionError::Execution(format!("failed to format interval: {e}")))?;
    Ok(true)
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
