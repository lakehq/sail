// SPDX-License-Identifier: Apache-2.0

use std::fmt::{self, Write};

use arrow::datatypes::{DataType, TimeUnit};
use chrono::{Datelike, FixedOffset, NaiveDateTime, Timelike};
use datafusion_common::{Result, exec_datafusion_err, internal_err};
use sail_common::datetime::calendar::{
    MICROS_PER_MILLI, MICROS_PER_SECOND, NANOS_PER_MICRO, WideCivilDateTime, day_of_year,
    days_from_civil_i128, iso_weekday_zero_monday, write_iso_offset,
};
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};

use super::locale::LocaleData;
use super::pattern::{
    DateTimeField, DateTimeFieldSpec, DateTimeFormat, DateTimeItem, FractionSpec, LocaleSpec,
    ZoneField, ZoneSpec, ZoneStyle,
};
use super::zone_names::{ZoneRule, format_zone_name, resolve_zone_rule};

#[inline]
fn ticks_to_micros_i64(ticks: i64, unit: TimeUnit) -> Option<i64> {
    match unit {
        TimeUnit::Second => ticks.checked_mul(MICROS_PER_SECOND),
        TimeUnit::Millisecond => ticks.checked_mul(MICROS_PER_MILLI),
        TimeUnit::Microsecond => Some(ticks),
        TimeUnit::Nanosecond => Some(ticks.div_euclid(NANOS_PER_MICRO)),
    }
}

/// Legacy display wrapper kept temporarily for structured CSV/JSON/XML callers until `PR 5`.
#[derive(Debug, Clone, Copy)]
pub struct TimeZoneDisplay<'a> {
    pub offset: FixedOffset,
    pub name: Option<&'a str>,
}

/// Legacy timestamp kind kept temporarily for structured CSV/JSON/XML callers until `PR 5`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimestampKind {
    Normal,
    LocalTimestamp,
    NonlocalTimestamp,
}

/// Legacy precision selector kept temporarily for structured CSV/JSON/XML callers until `PR 5`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimePrecision {
    Second,
    Millisecond,
    Microsecond,
    Nanosecond,
}

/// Legacy formatting input kept temporarily for structured CSV/JSON/XML callers until `PR 5`.
#[derive(Debug, Clone, Copy)]
pub struct DateTimeFormatInput<'a> {
    pub datetime: NaiveDateTime,
    pub timezone: Option<TimeZoneDisplay<'a>>,
    pub zone_id: Option<&'a str>,
    pub timestamp_kind: TimestampKind,
    pub precision: TimePrecision,
}

/// Wide timezone display metadata preserving the pre-parsed [`SparkTimeZone`], `raw_id`,
/// pre-resolved CLDR [`ZoneRule`], and `UtcSpan.is_dst` so `'z'`, `'zzzz'`, and `'VV'` match
/// OpenJDK 17 (`java.time.format.DateTimeFormatter`, `Locale.US`) without per-row lookups.
#[derive(Debug, Clone, Copy)]
pub struct WideTimeZoneDisplay<'a> {
    pub zone: SparkTimeZone,
    pub raw_id: &'a str,
    pub offset_secs: i32,
    pub utc_ticks: i64,
    pub unit: TimeUnit,
    pub is_dst: bool,
    pub zone_rule: Option<&'static ZoneRule>,
}

impl<'a> WideTimeZoneDisplay<'a> {
    #[inline]
    pub const fn from_parts(
        zone: SparkTimeZone,
        raw_id: &'a str,
        utc_ticks: i64,
        unit: TimeUnit,
        offset_secs: i32,
        is_dst: bool,
        zone_rule: Option<&'static ZoneRule>,
    ) -> Self {
        Self {
            zone,
            raw_id,
            offset_secs,
            utc_ticks,
            unit,
            is_dst,
            zone_rule,
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum FormatKind<'a> {
    Date,
    Time,
    DateTime,
    Zoned(WideTimeZoneDisplay<'a>),
}

/// Wide proleptic Gregorian formatting input supporting `±5.88M` years and nanosecond precision.
#[derive(Debug, Clone, Copy)]
pub struct WideDateTimeFormatInput<'a> {
    pub datetime: WideCivilDateTime,
    kind: FormatKind<'a>,
}

impl<'a> WideDateTimeFormatInput<'a> {
    /// Batch-amortized variant reusing both `cached_span` and a pre-resolved [`ZoneRule`].
    #[inline]
    pub fn from_utc_ticks_with_span_and_rule(
        ticks: i64,
        unit: TimeUnit,
        zone: SparkTimeZone,
        raw_id: &'a str,
        zone_rule: Option<&'static ZoneRule>,
        cached_span: &mut Option<UtcSpan>,
    ) -> Result<Self> {
        let (datetime, offset_secs) = zone
            .utc_to_local_civil_and_offset_with_span(ticks, unit, cached_span)
            .map_err(|e| exec_datafusion_err!("{e}"))?;
        let is_dst = if zone.fixed_offset_secs().is_some() {
            false
        } else if let Some(span) = *cached_span
            && ticks_to_micros_i64(ticks, unit).is_some_and(|us| span.contains(us))
        {
            span.is_dst
        } else {
            zone.is_daylight_savings_at_utc_ticks(ticks, unit)
        };
        Ok(Self {
            datetime,
            kind: FormatKind::Zoned(WideTimeZoneDisplay::from_parts(
                zone,
                raw_id,
                ticks,
                unit,
                offset_secs,
                is_dst,
                zone_rule,
            )),
        })
    }

    /// Interprets `TIMESTAMP_NTZ` `ticks` in `unit` on the wall-clock grid without a timezone.
    #[inline]
    pub fn from_ntz_ticks(ticks: i64, unit: TimeUnit) -> Result<Self> {
        Ok(Self {
            datetime: WideCivilDateTime::from_ntz_ticks(ticks, unit),
            kind: FormatKind::DateTime,
        })
    }

    /// Interprets Arrow `Date32` epoch `days` as a date-only (`LocalDate`) value.
    #[inline]
    pub fn from_date32(days: i32) -> Result<Self> {
        Ok(Self {
            datetime: WideCivilDateTime::from_date32(days),
            kind: FormatKind::Date,
        })
    }

    /// Interprets Arrow `Date64` epoch `millis` (`div_euclid(86_400_000)`) as a date-only (`LocalDate`) value.
    #[inline]
    pub fn from_date64(millis: i64) -> Result<Self> {
        Ok(Self {
            datetime: WideCivilDateTime::from_date64(millis),
            kind: FormatKind::Date,
        })
    }

    /// Interprets Arrow `Time32`/`Time64` `ticks` in `unit` as a time-only (`LocalTime`) value.
    #[inline]
    pub fn from_time_ticks(ticks: i64, unit: TimeUnit) -> Result<Self> {
        let datetime = WideCivilDateTime::from_time_ticks(ticks, unit).ok_or_else(|| {
            exec_datafusion_err!("TIME value {ticks} ({unit:?}) out of range [0, 1 day)")
        })?;
        Ok(Self {
            datetime,
            kind: FormatKind::Time,
        })
    }

    #[inline]
    const fn has_date(self) -> bool {
        !matches!(self.kind, FormatKind::Time)
    }

    #[inline]
    const fn has_time(self) -> bool {
        !matches!(self.kind, FormatKind::Date)
    }

    #[inline]
    const fn timezone(self) -> Option<WideTimeZoneDisplay<'a>> {
        match self.kind {
            FormatKind::Zoned(tz) => Some(tz),
            FormatKind::Date | FormatKind::Time | FormatKind::DateTime => None,
        }
    }
}

impl DateTimeFormat {
    /// Returns `true` when every required top-level item in `self` is supported for values of
    /// `data_type` (note that `Optional` `[...]` sections gracefully skip unsupported fields).
    pub(crate) fn supports_format_input_type(&self, data_type: &DataType) -> bool {
        let (has_date, has_time, has_zone) = match data_type {
            DataType::Null => return true,
            DataType::Date32 | DataType::Date64 => (true, false, false),
            DataType::Time32(_) | DataType::Time64(_) => (false, true, false),
            DataType::Timestamp(_, None) => (true, true, false),
            DataType::Timestamp(_, Some(_)) => (true, true, true),
            _ => return false,
        };
        self.items.iter().all(|item| match item {
            DateTimeItem::Literal(_) | DateTimeItem::Optional(_) => true,
            DateTimeItem::Field(spec) => {
                if spec.kind.is_time_field() {
                    has_time
                } else {
                    has_date
                }
            }
            DateTimeItem::Fraction(_) => has_time,
            DateTimeItem::Zone(_) => has_zone,
        })
    }

    /// Formats `input` directly into any [`std::fmt::Write`] sink (including
    /// `arrow::array::StringBuilder` or a reusable `String`) with zero per-row heap allocations.
    pub fn write_into(
        &self,
        input: WideDateTimeFormatInput<'_>,
        output: &mut (impl Write + ?Sized),
    ) -> Result<()> {
        format_items(&self.items, input, LocaleSpec::Default.data(), output)
    }

    /// Legacy bridge formatting `DateTimeFormatInput` into a `String` for structured CSV/JSON/XML
    /// callers until `PR 5`.
    pub fn format(&self, input: DateTimeFormatInput<'_>) -> Result<String> {
        let dt = input.datetime;
        let datetime = WideCivilDateTime {
            year: i64::from(dt.year()),
            month: dt.month() as u8,
            day: dt.day() as u8,
            hour: dt.hour() as u8,
            minute: dt.minute() as u8,
            second: dt.second() as u8,
            nanosecond: dt.nanosecond(),
        };
        let kind = match input.timezone {
            Some(tz_disp) => {
                let offset_secs = tz_disp.offset.local_minus_utc();
                let raw_id = input.zone_id.or(tz_disp.name).unwrap_or("UTC");
                let zone =
                    SparkTimeZone::parse(raw_id).unwrap_or(SparkTimeZone::FixedOffset(offset_secs));
                let utc_ticks = dt
                    .and_utc()
                    .timestamp_micros()
                    .saturating_sub(i64::from(offset_secs) * MICROS_PER_SECOND);
                let zone_rule = resolve_zone_rule(zone, raw_id);
                let is_dst = zone.fixed_offset_secs().is_none()
                    && zone.is_daylight_savings_at_utc_ticks(utc_ticks, TimeUnit::Microsecond);
                FormatKind::Zoned(WideTimeZoneDisplay::from_parts(
                    zone,
                    raw_id,
                    utc_ticks,
                    TimeUnit::Microsecond,
                    offset_secs,
                    is_dst,
                    zone_rule,
                ))
            }
            None => FormatKind::DateTime,
        };
        let mut output = String::new();
        self.write_into(WideDateTimeFormatInput { datetime, kind }, &mut output)?;
        Ok(output)
    }
}

fn format_items(
    items: &[DateTimeItem],
    input: WideDateTimeFormatInput<'_>,
    locale: &LocaleData,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    for item in items {
        match item {
            DateTimeItem::Literal(value) => write_str(output, value)?,
            DateTimeItem::Field(field_spec) => {
                format_field_spec(field_spec, input, locale, output)?;
            }
            DateTimeItem::Fraction(fraction_spec) => {
                format_fraction_spec(fraction_spec, input, output)?;
            }
            DateTimeItem::Zone(zone_spec) => {
                format_zone_spec(zone_spec, input, output)?;
            }
            DateTimeItem::Optional(nested) => {
                if optional_items_supported(nested, input) {
                    format_items(nested, input, locale, output)?;
                }
            }
        }
    }
    Ok(())
}

/// Returns whether all non-optional items directly inside an optional `[...]` section are
/// supported by `input` (`LocalDate`, `LocalTime`, `LocalDateTime`, or `ZonedDateTime`), matching
/// OpenJDK `CompositePrinterParser` (`optional = true`).
fn optional_items_supported(items: &[DateTimeItem], input: WideDateTimeFormatInput<'_>) -> bool {
    items.iter().all(|item| match item {
        DateTimeItem::Literal(_) | DateTimeItem::Optional(_) => true,
        DateTimeItem::Field(spec) => {
            if spec.kind.is_time_field() {
                input.has_time()
            } else {
                input.has_date()
            }
        }
        DateTimeItem::Fraction(_) => input.has_time(),
        DateTimeItem::Zone(_) => input.timezone().is_some(),
    })
}

#[inline]
fn write_str(output: &mut (impl Write + ?Sized), s: &str) -> Result<()> {
    output
        .write_str(s)
        .map_err(|e| exec_datafusion_err!("datetime format write failed: {e}"))
}

#[inline]
fn write_char(output: &mut (impl Write + ?Sized), c: char) -> Result<()> {
    output
        .write_char(c)
        .map_err(|e| exec_datafusion_err!("datetime format write failed: {e}"))
}

#[inline]
fn write_fmt(output: &mut (impl Write + ?Sized), args: fmt::Arguments<'_>) -> Result<()> {
    output
        .write_fmt(args)
        .map_err(|e| exec_datafusion_err!("datetime format write failed: {e}"))
}

#[inline]
fn write_2digits(val: u32, output: &mut (impl Write + ?Sized)) -> Result<()> {
    let buf = [b'0' + ((val / 10) % 10) as u8, b'0' + (val % 10) as u8];
    let Ok(s) = std::str::from_utf8(&buf) else {
        return internal_err!("2-digit ASCII buffer is valid UTF-8");
    };
    write_str(output, s)
}

#[inline]
fn write_4digits(val: u32, output: &mut (impl Write + ?Sized)) -> Result<()> {
    let buf = [
        b'0' + ((val / 1_000) % 10) as u8,
        b'0' + ((val / 100) % 10) as u8,
        b'0' + ((val / 10) % 10) as u8,
        b'0' + (val % 10) as u8,
    ];
    let Ok(s) = std::str::from_utf8(&buf) else {
        return internal_err!("4-digit ASCII buffer is valid UTF-8");
    };
    write_str(output, s)
}

#[inline]
fn format_year(
    abs: u64,
    is_negative: bool,
    count: usize,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    if count == 2 {
        return write_2digits((abs % 100) as u32, output);
    }
    if !is_negative && count == 4 && abs < 10_000 {
        return write_4digits(abs as u32, output);
    }
    if is_negative {
        return write_fmt(output, format_args!("-{abs:0count$}"));
    }
    if count >= 4 && abs >= 10_u64.saturating_pow(count as u32) {
        return write_fmt(output, format_args!("+{abs}"));
    }
    write_fmt(output, format_args!("{abs:0count$}"))
}

fn format_month(
    month: u8,
    count: usize,
    locale: &LocaleData,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    let idx = usize::from(month.saturating_sub(1));
    match count {
        1 => push_unsigned_padded(u64::from(month), 1, output),
        2 => write_2digits(u32::from(month), output),
        3 => write_str(output, locale.months_short.get(idx).copied().unwrap_or("")),
        _ => write_str(output, locale.months_full.get(idx).copied().unwrap_or("")),
    }
}

fn format_weekday_text(
    weekday: usize,
    count: usize,
    locale: &LocaleData,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    let table = if count == 4 {
        &locale.weekdays_full
    } else {
        &locale.weekdays_short
    };
    write_str(output, table.get(weekday).copied().unwrap_or(""))
}

fn format_quarter(
    quarter: u8,
    count: usize,
    locale: &LocaleData,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    let idx = usize::from(quarter.saturating_sub(1));
    match count {
        1 | 2 => push_unsigned_padded(u64::from(quarter), count, output),
        3 => write_str(
            output,
            locale.quarters_short.get(idx).copied().unwrap_or(""),
        ),
        _ => write_str(output, locale.quarters_full.get(idx).copied().unwrap_or("")),
    }
}

fn format_fraction(nanos: u32, count: usize, output: &mut (impl Write + ?Sized)) -> Result<()> {
    let take = count.min(9);
    if take == 0 {
        return Ok(());
    }
    let mut buf = [b'0'; 9];
    let mut rem = nanos;
    for slot in buf.iter_mut().rev() {
        *slot = b'0' + (rem % 10) as u8;
        rem /= 10;
    }
    let Some(slice) = buf.get(..take) else {
        return internal_err!("fraction width {take} exceeds 9");
    };
    let Ok(s) = std::str::from_utf8(slice) else {
        return internal_err!("fraction digits are valid ASCII");
    };
    write_str(output, s)
}

fn format_era(
    is_bc: bool,
    count: usize,
    locale: &LocaleData,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    let table = match count {
        4 => &locale.eras_full,
        5 => &locale.eras_narrow,
        _ => &locale.eras_short,
    };
    write_str(
        output,
        table.get(usize::from(!is_bc)).copied().unwrap_or(""),
    )
}

fn format_offset(
    offset_secs: i32,
    count: usize,
    zero_as_z: bool,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    let abs = offset_secs.unsigned_abs();
    // OpenJDK `OffsetIdPrinterParser`: widths 1..=3 ('X', 'XX', 'XXX') omit seconds and emit 'Z'
    // whenever truncated `absHours == 0 && absMinutes == 0` (`|offset_secs| < 60`).
    if zero_as_z && ((count <= 3 && abs < 60) || offset_secs == 0) {
        return write_char(output, 'Z');
    }
    let minutes = (abs % 3_600) / 60;
    let secs = abs % 60;
    match count {
        1 => push_offset(offset_secs, false, minutes != 0, false, output),
        2 => push_offset(offset_secs, false, true, false, output),
        3 => push_offset(offset_secs, true, true, false, output),
        4 => push_offset(offset_secs, false, true, secs != 0, output),
        5 => push_offset(offset_secs, true, true, secs != 0, output),
        _ => internal_err!("invalid ISO offset pattern width: {count}"),
    }
}

fn format_localized_offset(
    offset_secs: i32,
    count: usize,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    write_str(output, "GMT")?;
    if offset_secs == 0 {
        return Ok(());
    }
    let sign = if offset_secs < 0 { '-' } else { '+' };
    let abs = offset_secs.unsigned_abs();
    let hours = abs / 3_600;
    let minutes = (abs % 3_600) / 60;
    let secs = abs % 60;
    if count == 1 {
        write_fmt(output, format_args!("{sign}{hours}"))?;
        if minutes != 0 || secs != 0 {
            write_char(output, ':')?;
            write_2digits(minutes, output)?;
        }
        if secs != 0 {
            write_char(output, ':')?;
            write_2digits(secs, output)?;
        }
    } else {
        write_char(output, sign)?;
        write_2digits(hours, output)?;
        write_char(output, ':')?;
        write_2digits(minutes, output)?;
        if secs != 0 {
            write_char(output, ':')?;
            write_2digits(secs, output)?;
        }
    }
    Ok(())
}

fn push_offset(
    seconds: i32,
    colon: bool,
    include_minutes: bool,
    include_seconds: bool,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    let abs = seconds.unsigned_abs();
    // OpenJDK 17 `OffsetIdPrinterParser`: when seconds are truncated to 0 (`!include_seconds && abs < 60`),
    // the displayed offset is zero so the sign must be '+' (`+00`, `+0000`, `+00:00`), never '-'.
    let effective_zero = if include_seconds { abs == 0 } else { abs < 60 };
    let sign = if seconds < 0 && !effective_zero {
        '-'
    } else {
        '+'
    };
    let hours = abs / 3_600;
    let minutes = (abs % 3_600) / 60;
    let secs = abs % 60;
    write_char(output, sign)?;
    write_2digits(hours, output)?;
    if include_minutes {
        if colon {
            write_char(output, ':')?;
        }
        write_2digits(minutes, output)?;
    }
    if include_seconds {
        if colon {
            write_char(output, ':')?;
        }
        write_2digits(secs, output)?;
    }
    Ok(())
}

#[inline]
fn push_unsigned_padded(
    value: u64,
    width: usize,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    if width == 2 && value < 100 {
        return write_2digits(value as u32, output);
    }
    if width == 1 && value < 10 {
        return write_char(output, (b'0' + value as u8) as char);
    }
    write_fmt(output, format_args!("{value:0width$}"))
}

fn format_field_spec(
    spec: &DateTimeFieldSpec,
    input: WideDateTimeFormatInput<'_>,
    locale: &LocaleData,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    if spec.kind.is_time_field() && !input.has_time() {
        return Err(exec_datafusion_err!(
            "[INVALID_PARAMETER_VALUE.PATTERN] Unsupported time field {:?} for DATE value",
            spec.kind
        ));
    }
    if !spec.kind.is_time_field() && !input.has_date() {
        return Err(exec_datafusion_err!(
            "[INVALID_PARAMETER_VALUE.PATTERN] Unsupported date field {:?} for TIME value",
            spec.kind
        ));
    }
    let dt = input.datetime;
    match spec.kind {
        DateTimeField::Era => format_era(dt.year <= 0, spec.width, locale, output),
        DateTimeField::ProlepticYear => {
            format_year(dt.year.unsigned_abs(), dt.year < 0, spec.width, output)
        }
        DateTimeField::YearOfEra => {
            let yoe = if dt.year <= 0 {
                (1_i128 - i128::from(dt.year)) as u64
            } else {
                dt.year as u64
            };
            format_year(yoe, false, spec.width, output)
        }
        DateTimeField::QuarterOfYear => {
            let quarter = (dt.month.saturating_sub(1) / 3) + 1;
            format_quarter(quarter, spec.width, locale, output)
        }
        DateTimeField::MonthOfYear => format_month(dt.month, spec.width, locale, output),
        DateTimeField::DayOfMonth => push_unsigned_padded(u64::from(dt.day), spec.width, output),
        DateTimeField::DayOfYear => {
            let doy = day_of_year(dt.year, dt.month, dt.day).unwrap_or(1);
            push_unsigned_padded(u64::from(doy), spec.width, output)
        }
        DateTimeField::DayOfWeek => {
            let days = days_from_civil_i128(dt.year, dt.month, dt.day).unwrap_or(0);
            let dow0 = usize::from(iso_weekday_zero_monday(days.rem_euclid(7) as i64));
            format_weekday_text(dow0, spec.width, locale, output)
        }
        DateTimeField::AlignedWeekOfMonth => {
            let awom = u64::from((dt.day.saturating_sub(1)) % 7 + 1);
            push_unsigned_padded(awom, spec.width, output)
        }
        DateTimeField::AmPmOfDay => {
            let text = locale
                .am_pm
                .get(usize::from(dt.hour >= 12))
                .copied()
                .unwrap_or("");
            write_str(output, text)
        }
        DateTimeField::HourOfDay => push_unsigned_padded(u64::from(dt.hour), spec.width, output),
        DateTimeField::ClockHourOfDay => {
            let hour = if dt.hour == 0 { 24 } else { dt.hour };
            push_unsigned_padded(u64::from(hour), spec.width, output)
        }
        DateTimeField::HourOfAmPm => {
            push_unsigned_padded(u64::from(dt.hour % 12), spec.width, output)
        }
        DateTimeField::ClockHourOfAmPm => {
            let hour = dt.hour % 12;
            let clock = if hour == 0 { 12 } else { hour };
            push_unsigned_padded(u64::from(clock), spec.width, output)
        }
        DateTimeField::MinuteOfHour => {
            push_unsigned_padded(u64::from(dt.minute), spec.width, output)
        }
        DateTimeField::SecondOfMinute => {
            push_unsigned_padded(u64::from(dt.second), spec.width, output)
        }
    }
}

fn format_fraction_spec(
    spec: &FractionSpec,
    input: WideDateTimeFormatInput<'_>,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    if !input.has_time() {
        return Err(exec_datafusion_err!(
            "[INVALID_PARAMETER_VALUE.PATTERN] Unsupported fractional seconds field for DATE value"
        ));
    }
    format_fraction(input.datetime.nanosecond, spec.min_width, output)
}

fn format_zone_spec(
    spec: &ZoneSpec,
    input: WideDateTimeFormatInput<'_>,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    let Some(tz) = input.timezone() else {
        return Err(exec_datafusion_err!(
            "[INVALID_PARAMETER_VALUE.PATTERN] Unsupported timezone/offset field on zoneless datetime value"
        ));
    };
    match spec.kind {
        ZoneField::IsoOffset => format_offset(tz.offset_secs, spec.width, spec.zero_as_z, output),
        ZoneField::Rfc822Offset => push_offset(tz.offset_secs, false, true, false, output),
        ZoneField::LocalizedOffset => format_localized_offset(tz.offset_secs, spec.width, output),
        ZoneField::ZoneId => write_openjdk_zone_id(tz, output),
        ZoneField::ZoneName => write_openjdk_zone_name(tz, spec.style, output),
    }
}

/// Emits OpenJDK 17 `ZoneId.of(raw_id, SHORT_IDS).getId()` (`'VV'`).
fn write_openjdk_zone_id(
    tz: WideTimeZoneDisplay<'_>,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    if tz.raw_id.starts_with("SystemV/") {
        return write_str(output, tz.raw_id);
    }
    if let Some(name) = tz.zone.iana_name() {
        return write_str(output, name);
    }
    if let Some(secs) = tz.zone.fixed_offset_secs() {
        for prefix in ["UTC", "GMT", "UT"] {
            if let Some(rest) = tz.raw_id.strip_prefix(prefix)
                && (rest.is_empty() || rest.starts_with(['+', '-']))
            {
                write_str(output, prefix)?;
                return if secs == 0 {
                    Ok(())
                } else {
                    write_iso_offset(output, secs, false)
                        .map_err(|e| exec_datafusion_err!("datetime format write failed: {e}"))
                };
            }
        }
        return write_iso_offset(output, secs, true)
            .map_err(|e| exec_datafusion_err!("datetime format write failed: {e}"));
    }
    write_str(output, tz.raw_id)
}

/// Emits OpenJDK 17 `'z'` (`ZoneStyle::Short`) and `'zzzz'` (`ZoneStyle::Full`) in `Locale.US`.
fn write_openjdk_zone_name(
    tz: WideTimeZoneDisplay<'_>,
    style: ZoneStyle,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    if let Some(text) = format_zone_name(
        tz.zone,
        tz.raw_id,
        tz.zone_rule,
        tz.is_dst,
        tz.utc_ticks,
        tz.unit,
        style,
    ) {
        write_str(output, &text)
    } else if tz.zone.iana_name().is_some() {
        format_localized_offset(tz.offset_secs, 4, output)
    } else {
        write_openjdk_zone_id(tz, output)
    }
}
