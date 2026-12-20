// SPDX-License-Identifier: Apache-2.0

use std::fmt::{self, Write};

use arrow::datatypes::TimeUnit;
use chrono_tz::OffsetName;
use datafusion_common::{Result, exec_datafusion_err, internal_err};
use sail_common::datetime::calendar::{
    MILLIS_PER_DAY, NANOS_PER_DAY, NANOS_PER_SECOND, WideCivilDateTime, civil_from_days_i128,
    civil_from_days_wide, day_of_year, days_from_civil_i128, split_ticks_to_civil,
};
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};

use super::locale::LocaleData;
use super::pattern::{
    DateTimeField, DateTimeFieldSpec, DateTimeFormat, DateTimeItem, FieldStyle, FractionField,
    FractionSpec, ZoneField, ZoneSpec, ZoneStyle,
};

/// Wide timezone display metadata preserving both the pre-parsed [`SparkTimeZone`] and `&raw_id`
/// so `'z'`, `'zzzz'`, and `'VV'` match OpenJDK 17 (`java.time.format.DateTimeFormatter`, `Locale.US`).
#[derive(Debug, Clone, Copy)]
pub struct WideTimeZoneDisplay<'a> {
    pub zone: SparkTimeZone,
    pub raw_id: &'a str,
    pub offset_secs: i32,
    pub utc_ticks: i64,
    pub unit: TimeUnit,
}

impl<'a> WideTimeZoneDisplay<'a> {
    #[inline]
    pub const fn from_utc_ticks(
        zone: SparkTimeZone,
        raw_id: &'a str,
        utc_ticks: i64,
        unit: TimeUnit,
        offset_secs: i32,
    ) -> Self {
        Self {
            zone,
            raw_id,
            offset_secs,
            utc_ticks,
            unit,
        }
    }
}

/// Wide proleptic Gregorian formatting input supporting `±5.88M` years and nanosecond precision.
#[derive(Debug, Clone, Copy)]
pub struct WideDateTimeFormatInput<'a> {
    pub datetime: WideCivilDateTime,
    pub timezone: Option<WideTimeZoneDisplay<'a>>,
    pub(crate) has_date: bool,
    pub(crate) has_time: bool,
}

impl<'a> WideDateTimeFormatInput<'a> {
    /// Localizes UTC `ticks` in `unit` using `zone` and `raw_id`.
    #[inline]
    pub fn from_utc_ticks(
        ticks: i64,
        unit: TimeUnit,
        zone: SparkTimeZone,
        raw_id: &'a str,
    ) -> Result<Self> {
        let (datetime, offset_secs) = zone
            .utc_to_local_civil_and_offset(ticks, unit)
            .map_err(|e| exec_datafusion_err!("{e}"))?;
        Ok(Self {
            datetime,
            timezone: Some(WideTimeZoneDisplay::from_utc_ticks(
                zone,
                raw_id,
                ticks,
                unit,
                offset_secs,
            )),
            has_date: true,
            has_time: true,
        })
    }

    /// Batch-amortized variant of [`Self::from_utc_ticks`] reusing `cached_span`.
    #[inline]
    pub fn from_utc_ticks_with_span(
        ticks: i64,
        unit: TimeUnit,
        zone: SparkTimeZone,
        raw_id: &'a str,
        cached_span: &mut Option<UtcSpan>,
    ) -> Result<Self> {
        let (datetime, offset_secs) = zone
            .utc_to_local_civil_and_offset_with_span(ticks, unit, cached_span)
            .map_err(|e| exec_datafusion_err!("{e}"))?;
        Ok(Self {
            datetime,
            timezone: Some(WideTimeZoneDisplay::from_utc_ticks(
                zone,
                raw_id,
                ticks,
                unit,
                offset_secs,
            )),
            has_date: true,
            has_time: true,
        })
    }

    /// Interprets `TIMESTAMP_NTZ` `ticks` in `unit` on the wall-clock grid without a timezone.
    #[inline]
    pub fn from_ntz_ticks(ticks: i64, unit: TimeUnit) -> Result<Self> {
        let datetime = split_ticks_to_civil(ticks, unit).ok_or_else(|| {
            exec_datafusion_err!("cannot convert TIMESTAMP_NTZ ticks {ticks} to civil datetime")
        })?;
        Ok(Self {
            datetime,
            timezone: None,
            has_date: true,
            has_time: true,
        })
    }

    /// Interprets Arrow `Date32` epoch `days` as a date-only (`LocalDate`) value.
    #[inline]
    pub fn from_date32(days: i32) -> Result<Self> {
        let (year, month, day) = civil_from_days_wide(i64::from(days)).ok_or_else(|| {
            exec_datafusion_err!("cannot convert Date32 {days} to civil datetime")
        })?;
        Ok(Self {
            datetime: WideCivilDateTime {
                year,
                month,
                day,
                hour: 0,
                minute: 0,
                second: 0,
                nanosecond: 0,
            },
            timezone: None,
            has_date: true,
            has_time: false,
        })
    }

    /// Interprets Arrow `Date64` epoch `millis` (`div_euclid(86_400_000)`) as a date-only (`LocalDate`) value.
    #[inline]
    pub fn from_date64(millis: i64) -> Result<Self> {
        let days = millis.div_euclid(MILLIS_PER_DAY);
        let (year, month, day) = civil_from_days_wide(days).ok_or_else(|| {
            exec_datafusion_err!("cannot convert Date64 {millis} to civil datetime")
        })?;
        Ok(Self {
            datetime: WideCivilDateTime {
                year,
                month,
                day,
                hour: 0,
                minute: 0,
                second: 0,
                nanosecond: 0,
            },
            timezone: None,
            has_date: true,
            has_time: false,
        })
    }

    /// Interprets time-of-day `nanos` (`0..86_400_000_000_000`) as a time-only (`LocalTime`) value.
    #[inline]
    pub fn from_time_nanos(nanos: i64) -> Result<Self> {
        if !(0..NANOS_PER_DAY).contains(&nanos) {
            return Err(exec_datafusion_err!(
                "TIME nanoseconds {nanos} out of range [0, {NANOS_PER_DAY})"
            ));
        }
        let total_secs = nanos / NANOS_PER_SECOND;
        let nanosecond = (nanos % NANOS_PER_SECOND) as u32;
        Ok(Self {
            datetime: WideCivilDateTime {
                year: 1970,
                month: 1,
                day: 1,
                hour: (total_secs / 3_600) as u8,
                minute: ((total_secs % 3_600) / 60) as u8,
                second: (total_secs % 60) as u8,
                nanosecond,
            },
            timezone: None,
            has_date: false,
            has_time: true,
        })
    }
}

impl DateTimeFormat {
    /// Formats `input` directly into any [`std::fmt::Write`] sink (including
    /// `arrow::array::StringBuilder` or a reusable `String`) with zero per-row heap allocations.
    pub fn write_into(
        &self,
        input: WideDateTimeFormatInput<'_>,
        output: &mut (impl Write + ?Sized),
    ) -> Result<()> {
        format_items(&self.items, input, self.locale.data(), output)
    }

    /// Formats `input` into a newly allocated [`String`].
    pub fn format_wide(&self, input: WideDateTimeFormatInput<'_>) -> Result<String> {
        let mut output = String::with_capacity(32);
        self.write_into(input, &mut output)?;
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
                input.has_time
            } else {
                input.has_date
            }
        }
        DateTimeItem::Fraction(_) => input.has_time,
        DateTimeItem::Zone(_) => input.timezone.is_some(),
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

fn format_proleptic_year(
    year: i64,
    count: usize,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    if count == 2 {
        let two_digit = (year % 100).unsigned_abs();
        return write_fmt(output, format_args!("{two_digit:02}"));
    }
    if count >= 4 {
        let threshold = 10_i64.saturating_pow(count as u32);
        if year < 0 {
            return write_fmt(
                output,
                format_args!("-{:0width$}", year.unsigned_abs(), width = count),
            );
        } else if year >= threshold {
            return write_fmt(output, format_args!("+{year}"));
        } else {
            return write_fmt(output, format_args!("{year:0width$}", width = count));
        }
    }
    let pad = if count == 1 { 1 } else { count };
    if year < 0 {
        write_fmt(
            output,
            format_args!("-{:0width$}", year.unsigned_abs(), width = pad),
        )
    } else {
        write_fmt(output, format_args!("{year:0width$}", width = pad))
    }
}

fn format_year_of_era(yoe: u64, count: usize, output: &mut (impl Write + ?Sized)) -> Result<()> {
    if count == 2 {
        return write_fmt(output, format_args!("{:02}", yoe % 100));
    }
    if count >= 4 {
        let threshold = 10_u64.saturating_pow(count as u32);
        if yoe >= threshold {
            return write_fmt(output, format_args!("+{yoe}"));
        }
        return write_fmt(output, format_args!("{yoe:0width$}", width = count));
    }
    let pad = if count == 1 { 1 } else { count };
    write_fmt(output, format_args!("{yoe:0width$}", width = pad))
}

fn format_month(
    month: u8,
    count: usize,
    locale: &LocaleData,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    let idx = usize::from(month.saturating_sub(1));
    match count {
        1 => write_fmt(output, format_args!("{month}")),
        2 => write_fmt(output, format_args!("{month:02}")),
        3 => write_str(output, locale.months_short.get(idx).copied().unwrap_or("")),
        4 => write_str(output, locale.months_full.get(idx).copied().unwrap_or("")),
        _ => write_str(
            output,
            first_char(locale.months_full.get(idx).copied().unwrap_or("")),
        ),
    }
}

fn format_weekday_text(
    weekday: usize,
    count: usize,
    locale: &LocaleData,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    match count {
        4 => write_str(
            output,
            locale.weekdays_full.get(weekday).copied().unwrap_or(""),
        ),
        5.. => write_str(
            output,
            first_char(locale.weekdays_full.get(weekday).copied().unwrap_or("")),
        ),
        _ => write_str(
            output,
            locale.weekdays_short.get(weekday).copied().unwrap_or(""),
        ),
    }
}

fn first_char(value: &str) -> &str {
    value
        .char_indices()
        .nth(1)
        .and_then(|(index, _)| value.get(..index))
        .unwrap_or(value)
}

fn format_quarter(
    quarter: u8,
    count: usize,
    locale: &LocaleData,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    let idx = usize::from(quarter.saturating_sub(1));
    match count {
        1 => write_fmt(output, format_args!("{quarter}")),
        2 => write_fmt(output, format_args!("{quarter:02}")),
        3 => write_str(
            output,
            locale.quarters_short.get(idx).copied().unwrap_or(""),
        ),
        4 => write_str(output, locale.quarters_full.get(idx).copied().unwrap_or("")),
        _ => write_fmt(output, format_args!("{quarter}")),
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
    let index = usize::from(!is_bc);
    let text = match count {
        1..=3 => locale.eras_short.get(index).copied().unwrap_or(""),
        4 => locale.eras_full.get(index).copied().unwrap_or(""),
        5 => locale.eras_narrow.get(index).copied().unwrap_or(""),
        _ => locale.eras_short.get(index).copied().unwrap_or(""),
    };
    write_str(output, text)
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
        // Short localized offset ('O'): `GMT+8`, `GMT+5:30`, `GMT+5:30:45`.
        write_fmt(output, format_args!("{sign}{hours}"))?;
        if minutes != 0 || secs != 0 {
            write_fmt(output, format_args!(":{minutes:02}"))?;
        }
        if secs != 0 {
            write_fmt(output, format_args!(":{secs:02}"))?;
        }
        Ok(())
    } else {
        // Full localized offset ('OOOO' / 'ZZZZ'): `GMT+08:00`, `GMT+05:30:45`.
        write_fmt(output, format_args!("{sign}{hours:02}:{minutes:02}"))?;
        if secs != 0 {
            write_fmt(output, format_args!(":{secs:02}"))?;
        }
        Ok(())
    }
}

fn push_offset(
    seconds: i32,
    colon: bool,
    include_minutes: bool,
    include_seconds: bool,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    let sign = if seconds < 0 { '-' } else { '+' };
    let abs = seconds.unsigned_abs();
    let hours = abs / 3_600;
    let minutes = (abs % 3_600) / 60;
    let secs = abs % 60;
    write_fmt(output, format_args!("{sign}{hours:02}"))?;
    if include_minutes {
        if colon {
            write_char(output, ':')?;
        }
        write_fmt(output, format_args!("{minutes:02}"))?;
    }
    if include_seconds {
        if colon {
            write_char(output, ':')?;
        }
        write_fmt(output, format_args!("{secs:02}"))?;
    }
    Ok(())
}

fn push_unsigned_padded(
    value: u64,
    width: usize,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    if width <= 1 {
        write_fmt(output, format_args!("{value}"))
    } else {
        write_fmt(output, format_args!("{value:0width$}", width = width))
    }
}

fn iso_week_year_and_week(year: i64, month: u8, day: u8) -> (i64, u8) {
    let Some(days) = days_from_civil_i128(year, month, day) else {
        return (year, 1);
    };
    let dow = (days.rem_euclid(7) + 3).rem_euclid(7);
    let thursday_days = days + (3 - dow);
    let Some((iso_year, _, _)) = civil_from_days_i128(thursday_days) else {
        return (year, 1);
    };
    let Some(jan1) = days_from_civil_i128(iso_year, 1, 1) else {
        return (iso_year, 1);
    };
    let week = ((thursday_days - jan1) / 7 + 1) as u8;
    (iso_year, week)
}

fn format_field_spec(
    spec: &DateTimeFieldSpec,
    input: WideDateTimeFormatInput<'_>,
    locale: &LocaleData,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    if spec.kind.is_time_field() && !input.has_time {
        return Err(exec_datafusion_err!(
            "[INVALID_PARAMETER_VALUE.PATTERN] Unsupported time field {:?} for DATE value",
            spec.kind
        ));
    }
    if !spec.kind.is_time_field() && !input.has_date {
        return Err(exec_datafusion_err!(
            "[INVALID_PARAMETER_VALUE.PATTERN] Unsupported date field {:?} for TIME value",
            spec.kind
        ));
    }
    let dt = input.datetime;
    match spec.kind {
        DateTimeField::Era => format_era(dt.year <= 0, spec.width, locale, output),
        DateTimeField::ProlepticYear => format_proleptic_year(dt.year, spec.width, output),
        DateTimeField::YearOfEra => {
            let yoe = if dt.year <= 0 {
                (1_i128 - i128::from(dt.year)) as u64
            } else {
                dt.year as u64
            };
            format_year_of_era(yoe, spec.width, output)
        }
        DateTimeField::WeekBasedYear => {
            let (iso_year, _) = iso_week_year_and_week(dt.year, dt.month, dt.day);
            format_proleptic_year(iso_year, spec.width, output)
        }
        DateTimeField::QuarterOfYear => {
            let quarter = (dt.month.saturating_sub(1) / 3) + 1;
            format_quarter(quarter, spec.width, locale, output)
        }
        DateTimeField::MonthOfYear => format_month(dt.month, spec.width, locale, output),
        DateTimeField::DayOfMonth => push_unsigned_padded(u64::from(dt.day), spec.width, output),
        DateTimeField::DayOfYear => {
            let doy = day_of_year(dt.year, dt.month, dt.day).unwrap_or(1);
            if spec.width == 1 {
                write_fmt(output, format_args!("{doy}"))
            } else {
                write_fmt(output, format_args!("{doy:0width$}", width = spec.width))
            }
        }
        DateTimeField::DayOfWeek => {
            let days = days_from_civil_i128(dt.year, dt.month, dt.day).unwrap_or(0);
            let dow0 = (days.rem_euclid(7) + 3).rem_euclid(7) as usize;
            match spec.style {
                FieldStyle::Numeric | FieldStyle::LocalizedNumeric => {
                    push_unsigned_padded((dow0 + 1) as u64, spec.width, output)
                }
                _ => format_weekday_text(dow0, spec.width, locale, output),
            }
        }
        DateTimeField::WeekOfWeekBasedYear => {
            let (_, iso_week) = iso_week_year_and_week(dt.year, dt.month, dt.day);
            push_unsigned_padded(u64::from(iso_week), spec.width, output)
        }
        DateTimeField::WeekOfMonth => {
            let wom = u64::from((dt.day.saturating_sub(1)) / 7 + 1);
            push_unsigned_padded(wom, spec.width, output)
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
        DateTimeField::MilliOfDay => {
            let millis = ((u64::from(dt.hour) * 60 + u64::from(dt.minute)) * 60
                + u64::from(dt.second))
                * 1_000
                + u64::from(dt.nanosecond / 1_000_000);
            push_unsigned_padded(millis, spec.width, output)
        }
        DateTimeField::NanoOfSecond => {
            push_unsigned_padded(u64::from(dt.nanosecond), spec.width, output)
        }
        DateTimeField::NanoOfDay => {
            let nanos = ((u64::from(dt.hour) * 60 + u64::from(dt.minute)) * 60
                + u64::from(dt.second))
                * 1_000_000_000
                + u64::from(dt.nanosecond);
            push_unsigned_padded(nanos, spec.width, output)
        }
    }
}

fn format_fraction_spec(
    spec: &FractionSpec,
    input: WideDateTimeFormatInput<'_>,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    if !input.has_time {
        return Err(exec_datafusion_err!(
            "[INVALID_PARAMETER_VALUE.PATTERN] Unsupported fractional seconds field for DATE value"
        ));
    }
    let dt = input.datetime;
    match spec.field {
        FractionField::NanoOfSecond => format_fraction(dt.nanosecond, spec.min_width, output),
    }
}

fn format_zone_spec(
    spec: &ZoneSpec,
    input: WideDateTimeFormatInput<'_>,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    let Some(tz) = input.timezone else {
        return Err(exec_datafusion_err!(
            "[INVALID_PARAMETER_VALUE.PATTERN] Unsupported timezone/offset field on zoneless datetime value"
        ));
    };
    let offset_secs = tz.offset_secs;
    match spec.kind {
        ZoneField::IsoOffset => format_offset(offset_secs, spec.width, spec.zero_as_z, output),
        ZoneField::Rfc822Offset => push_offset(offset_secs, false, true, false, output),
        ZoneField::LocalizedOffset => format_localized_offset(offset_secs, spec.width, output),
        ZoneField::ZoneId => write_openjdk_zone_id(tz, output),
        ZoneField::ZoneName => write_openjdk_zone_name(tz, spec.style, output),
    }
}

fn write_canonical_offset_id(
    offset_secs: i32,
    zero_as_z: bool,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    if offset_secs == 0 {
        return if zero_as_z {
            write_char(output, 'Z')
        } else {
            Ok(())
        };
    }
    let abs = offset_secs.unsigned_abs();
    push_offset(offset_secs, true, true, !abs.is_multiple_of(60), output)
}

/// Emits OpenJDK 17 `ZoneId.of(raw_id, SHORT_IDS).getId()` (`'VV'`).
fn write_openjdk_zone_id(
    tz: WideTimeZoneDisplay<'_>,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    if tz.raw_id.starts_with("SystemV/") {
        return write_str(output, tz.raw_id);
    }
    match tz.zone {
        SparkTimeZone::Iana(iana) => write_str(output, iana.name()),
        SparkTimeZone::SystemV(_) => write_str(output, tz.raw_id),
        SparkTimeZone::FixedOffset(secs) => {
            for prefix in ["UTC", "GMT", "UT"] {
                if let Some(rest) = tz.raw_id.strip_prefix(prefix)
                    && (rest.is_empty() || rest.starts_with(['+', '-']))
                {
                    write_str(output, prefix)?;
                    return write_canonical_offset_id(secs, false, output);
                }
            }
            write_canonical_offset_id(secs, true, output)
        }
    }
}

fn systemv_display_names(raw_id: &str, offset_secs: i32) -> Option<(&'static str, &'static str)> {
    match raw_id {
        "SystemV/AST4" => Some(("AST", "Atlantic Standard Time")),
        "SystemV/EST5" => Some(("EST", "Eastern Standard Time")),
        "SystemV/CST6" => Some(("CST", "Central Standard Time")),
        "SystemV/MST7" => Some(("MST", "Mountain Standard Time")),
        "SystemV/PST8" => Some(("PST", "Pitcairn Time")),
        "SystemV/YST9" => Some(("YST", "Gambier Time")),
        "SystemV/HST10" => Some(("HST", "Hawaii-Aleutian Standard Time")),
        "SystemV/AST4ADT" => Some(if offset_secs == -3 * 3_600 {
            ("ADT", "Atlantic Daylight Time")
        } else {
            ("AST", "Atlantic Standard Time")
        }),
        "SystemV/EST5EDT" => Some(if offset_secs == -4 * 3_600 {
            ("EDT", "Eastern Daylight Time")
        } else {
            ("EST", "Eastern Standard Time")
        }),
        "SystemV/CST6CDT" => Some(if offset_secs == -5 * 3_600 {
            ("CDT", "Central Daylight Time")
        } else {
            ("CST", "Central Standard Time")
        }),
        "SystemV/MST7MDT" => Some(if offset_secs == -6 * 3_600 {
            ("MDT", "Mountain Daylight Time")
        } else {
            ("MST", "Mountain Standard Time")
        }),
        "SystemV/PST8PDT" => Some(if offset_secs == -7 * 3_600 {
            ("PDT", "Pacific Daylight Time")
        } else {
            ("PST", "Pacific Standard Time")
        }),
        "SystemV/YST9YDT" => Some(if offset_secs == -8 * 3_600 {
            ("YDT", "Yukon Daylight Time")
        } else {
            ("YST", "Yukon Standard Time")
        }),
        _ => None,
    }
}

fn cldr_full_name_for_abbr(zone_name: &str, abbr: &str) -> Option<&'static str> {
    match abbr {
        "UTC" | "UCT" => Some("Coordinated Universal Time"),
        "GMT" => Some("Greenwich Mean Time"),
        "PST" => Some("Pacific Standard Time"),
        "PDT" => Some("Pacific Daylight Time"),
        "EST" => Some("Eastern Standard Time"),
        "EDT" => Some("Eastern Daylight Time"),
        "CST" => {
            if zone_name == "Asia/Taipei" {
                Some("Taipei Standard Time")
            } else if zone_name.starts_with("Asia/") || zone_name == "PRC" {
                Some("China Standard Time")
            } else if zone_name == "America/Havana" || zone_name == "Cuba" {
                Some("Cuba Standard Time")
            } else {
                Some("Central Standard Time")
            }
        }
        "CDT" => {
            if zone_name == "America/Havana" || zone_name == "Cuba" {
                Some("Cuba Daylight Time")
            } else {
                Some("Central Daylight Time")
            }
        }
        "MST" => Some("Mountain Standard Time"),
        "MDT" => Some("Mountain Daylight Time"),
        "AKST" => Some("Alaska Standard Time"),
        "AKDT" => Some("Alaska Daylight Time"),
        "HST" => Some("Hawaii-Aleutian Standard Time"),
        "HDT" => Some("Hawaii-Aleutian Daylight Time"),
        "AST" => {
            if zone_name.starts_with("Asia/") {
                Some("Arabian Standard Time")
            } else {
                Some("Atlantic Standard Time")
            }
        }
        "ADT" => Some("Atlantic Daylight Time"),
        "NST" => Some("Newfoundland Standard Time"),
        "NDT" => Some("Newfoundland Daylight Time"),
        "BST" => Some("British Summer Time"),
        "CET" => Some("Central European Standard Time"),
        "CEST" => Some("Central European Summer Time"),
        "EET" => Some("Eastern European Standard Time"),
        "EEST" => Some("Eastern European Summer Time"),
        "WET" => Some("Western European Standard Time"),
        "WEST" => Some("Western European Summer Time"),
        "MSK" => Some("Moscow Standard Time"),
        "IST" => {
            if zone_name == "Europe/Dublin" || zone_name == "Eire" {
                Some("Irish Standard Time")
            } else if zone_name == "Asia/Jerusalem"
                || zone_name == "Asia/Tel_Aviv"
                || zone_name == "Israel"
            {
                Some("Israel Standard Time")
            } else {
                Some("India Standard Time")
            }
        }
        "IDT" => Some("Israel Daylight Time"),
        "JST" => Some("Japan Standard Time"),
        "KST" => Some("Korean Standard Time"),
        "HKT" => Some("Hong Kong Standard Time"),
        "SGT" => Some("Singapore Standard Time"),
        "PKT" => Some("Pakistan Standard Time"),
        "WIB" => Some("Western Indonesia Time"),
        "WITA" => Some("Central Indonesia Time"),
        "WIT" => Some("Eastern Indonesia Time"),
        "AEST" => Some("Australian Eastern Standard Time"),
        "AEDT" => Some("Australian Eastern Daylight Time"),
        "ACST" => Some("Australian Central Standard Time"),
        "ACDT" => Some("Australian Central Daylight Time"),
        "AWST" => Some("Australian Western Standard Time"),
        "NZST" => Some("New Zealand Standard Time"),
        "NZDT" => Some("New Zealand Daylight Time"),
        "ChST" => Some("Chamorro Standard Time"),
        "SST" => Some("Samoa Standard Time"),
        "EAT" => Some("East Africa Time"),
        "CAT" => Some("Central Africa Time"),
        "WAT" => Some("West Africa Time"),
        "SAST" => Some("South Africa Standard Time"),
        "ART" => Some("Argentina Standard Time"),
        "BRT" => Some("Brasilia Standard Time"),
        "BRST" => Some("Brasilia Summer Time"),
        "BDT" => Some("Bangladesh Standard Time"),
        "ICT" => Some("Indochina Time"),
        "AMT" => Some("Armenia Standard Time"),
        "WSST" => Some("Apia Standard Time"),
        "WSDT" => Some("Apia Daylight Time"),
        "SBT" => Some("Solomon Islands Time"),
        "GST" => Some("Gulf Standard Time"),
        "NPT" => Some("Nepal Time"),
        "TRT" => Some("Turkey Time"),
        _ => None,
    }
}

/// CLDR `Locale.US` `(short, full)` fallback for IANA zones whose modern `tzdata` entries carry
/// numeric designations (`"-03"`, `"+06"`, `"+04"`, `"+07"`, `"+11"`, `"+13"`, etc.) instead of
/// traditional alphabetic abbreviations, matching OpenJDK 17 `ZoneName` / CLDR metazones.
fn cldr_zone_names_fallback(
    zone_name: &str,
    offset_secs: i32,
) -> Option<(&'static str, &'static str)> {
    if zone_name.starts_with("America/Argentina/") || zone_name == "America/Buenos_Aires" {
        return Some(if offset_secs == -2 * 3_600 {
            ("ARST", "Argentina Summer Time")
        } else {
            ("ART", "Argentina Standard Time")
        });
    }
    match zone_name {
        "America/Sao_Paulo" | "Brazil/East" => Some(if offset_secs == -2 * 3_600 {
            ("BRST", "Brasilia Summer Time")
        } else {
            ("BRT", "Brasilia Standard Time")
        }),
        "Asia/Dhaka" | "Asia/Dacca" => Some(if offset_secs == 7 * 3_600 {
            ("BDST", "Bangladesh Summer Time")
        } else {
            ("BDT", "Bangladesh Standard Time")
        }),
        "Asia/Ho_Chi_Minh" | "Asia/Saigon" | "Asia/Bangkok" | "Asia/Phnom_Penh"
        | "Asia/Vientiane" => Some(("ICT", "Indochina Time")),
        "Asia/Yerevan" => Some(if offset_secs == 5 * 3_600 {
            ("AMST", "Armenia Summer Time")
        } else {
            ("AMT", "Armenia Standard Time")
        }),
        "Pacific/Apia" => Some(if offset_secs == 14 * 3_600 {
            ("WSDT", "Apia Daylight Time")
        } else if offset_secs == -11 * 3_600 {
            ("SST", "Samoa Standard Time")
        } else {
            ("WSST", "Apia Standard Time")
        }),
        "Pacific/Guadalcanal" => Some(("SBT", "Solomon Islands Time")),
        "Asia/Dubai" | "Asia/Muscat" => Some(("GST", "Gulf Standard Time")),
        "Asia/Tbilisi" => Some(("GET", "Georgia Standard Time")),
        "Asia/Baku" => Some(("AZT", "Azerbaijan Standard Time")),
        "Asia/Tashkent" | "Asia/Samarkand" => Some(("UZT", "Uzbekistan Standard Time")),
        "Asia/Almaty" => Some(("ALMT", "Alma-Ata Time")),
        "Asia/Kathmandu" | "Asia/Katmandu" => Some(("NPT", "Nepal Time")),
        "Asia/Colombo" => Some(("IST", "India Standard Time")),
        "Asia/Yangon" | "Asia/Rangoon" => Some(("MMT", "Myanmar Time")),
        "Asia/Kuala_Lumpur" | "Asia/Kuching" => Some(("MYT", "Malaysia Time")),
        "Asia/Singapore" | "Singapore" => Some(("SGT", "Singapore Standard Time")),
        "Asia/Manila" => Some(("PST", "Philippine Standard Time")),
        "America/Bogota" => Some(("COT", "Colombia Time")),
        "America/Lima" => Some(("PET", "Peru Time")),
        "America/Santiago" => Some(if offset_secs == -3 * 3_600 {
            ("CLST", "Chile Summer Time")
        } else {
            ("CLT", "Chile Standard Time")
        }),
        "America/Caracas" => Some(("VET", "Venezuela Time")),
        "America/Montevideo" => Some(("UYT", "Uruguay Standard Time")),
        "Europe/Istanbul" | "Asia/Istanbul" | "Turkey" => Some(("TRT", "Turkey Time")),
        "Europe/Moscow" => Some(("MSK", "Moscow Standard Time")),
        "Pacific/Fiji" => Some(("FJT", "Fiji Standard Time")),
        "Pacific/Noumea" => Some(("NCT", "New Caledonia Standard Time")),
        "Pacific/Port_Moresby" => Some(("PGT", "Papua New Guinea Time")),
        "Pacific/Tahiti" => Some(("TAHT", "Tahiti Time")),
        "Indian/Mauritius" => Some(("MUT", "Mauritius Standard Time")),
        "Indian/Maldives" => Some(("MVT", "Maldives Time")),
        _ => None,
    }
}

/// Emits OpenJDK 17 `'z'` (`ZoneStyle::Short`) and `'zzzz'` (`ZoneStyle::Full`) in `Locale.US`.
fn write_openjdk_zone_name(
    tz: WideTimeZoneDisplay<'_>,
    style: ZoneStyle,
    output: &mut (impl Write + ?Sized),
) -> Result<()> {
    if let Some((short, full)) = systemv_display_names(tz.raw_id, tz.offset_secs) {
        return write_str(
            output,
            if style == ZoneStyle::Full {
                full
            } else {
                short
            },
        );
    }
    match tz.zone {
        SparkTimeZone::SystemV(_) => write_str(output, tz.raw_id),
        SparkTimeZone::FixedOffset(secs) => {
            if secs == 0 {
                if let Some(rest) = tz.raw_id.strip_prefix("UTC")
                    && (rest.is_empty() || rest.starts_with(['+', '-']))
                {
                    return write_str(
                        output,
                        if style == ZoneStyle::Full {
                            "Coordinated Universal Time"
                        } else {
                            "UTC"
                        },
                    );
                }
                if let Some(rest) = tz.raw_id.strip_prefix("GMT")
                    && (rest.is_empty() || rest.starts_with(['+', '-']))
                {
                    return write_str(
                        output,
                        if style == ZoneStyle::Full {
                            "Greenwich Mean Time"
                        } else {
                            "GMT"
                        },
                    );
                }
            }
            write_openjdk_zone_id(tz, output)
        }
        SparkTimeZone::Iana(iana) => {
            let tz_offset = tz.zone.iana_tz_offset_at_utc_ticks(tz.utc_ticks, tz.unit);
            let abbr_opt = tz_offset
                .as_ref()
                .and_then(|off| off.abbreviation())
                .filter(|abbr| !abbr.is_empty() && !abbr.starts_with(['+', '-']));

            if let Some(abbr) = abbr_opt {
                if style == ZoneStyle::Full {
                    if let Some(full) = cldr_full_name_for_abbr(iana.name(), abbr).or_else(|| {
                        cldr_zone_names_fallback(iana.name(), tz.offset_secs).map(|(_, full)| full)
                    }) {
                        write_str(output, full)
                    } else {
                        format_localized_offset(tz.offset_secs, 4, output)
                    }
                } else {
                    write_str(output, abbr)
                }
            } else if let Some((short, full)) =
                cldr_zone_names_fallback(iana.name(), tz.offset_secs)
            {
                write_str(
                    output,
                    if style == ZoneStyle::Full {
                        full
                    } else {
                        short
                    },
                )
            } else {
                format_localized_offset(tz.offset_secs, 4, output)
            }
        }
    }
}
