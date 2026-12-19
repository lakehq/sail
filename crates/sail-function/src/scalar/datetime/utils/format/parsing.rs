// SPDX-License-Identifier: Apache-2.0

use arrow::datatypes::TimeUnit;
use chrono::{FixedOffset, NaiveDate, NaiveDateTime, NaiveTime};
use datafusion_common::{Result, exec_datafusion_err, internal_err};
use sail_common::datetime::calendar::{
    MICROS_PER_SECOND, MILLIS_PER_SECOND, NANOS_PER_MICRO, NANOS_PER_SECOND, SECONDS_PER_DAY,
    WideCivilDateTime, civil_from_days_i128, civil_to_micros_i128, date32_from_civil,
    days_from_civil_i128, days_in_month, is_leap_year,
};
use sail_common::datetime::timezone::SparkTimeZone;

use super::locale::LocaleData;
use super::pattern::{
    DateTimeField, DateTimeFieldSpec, DateTimeFormat, DateTimeItem, FieldStyle, FractionField,
    FractionSpec, SignStyle, ZoneField, ZoneSpec,
};

/// Wide proleptic Gregorian parse result supporting `±5.88M` years, nanosecond fractions,
/// explicit UTC offsets, pre-parsed [`SparkTimeZone`], and DST disambiguation hints (`'z'`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WideParsedDateTime {
    pub datetime: WideCivilDateTime,
    pub offset_secs: Option<i32>,
    pub timezone: Option<SparkTimeZone>,
    pub raw_timezone: Option<String>,
    pub preferred_offset_secs: Option<i32>,
}

impl WideParsedDateTime {
    /// Converts the parsed calendar date to Arrow `Date32` epoch days (`±5.88M` years).
    #[inline]
    pub fn to_date32(&self) -> Result<i32> {
        let dt = self.datetime;
        date32_from_civil(dt.year, dt.month, dt.day).ok_or_else(|| {
            exec_datafusion_err!(
                "[DATETIME_OVERFLOW] parsed date {}-{:02}-{:02} overflows Date32",
                dt.year,
                dt.month,
                dt.day
            )
        })
    }

    /// Converts the parsed time-of-day to nanoseconds since midnight (`0..86_400_000_000_000`).
    #[inline]
    pub fn to_time_nanos(&self) -> i64 {
        let dt = self.datetime;
        ((i64::from(dt.hour) * 3_600 + i64::from(dt.minute) * 60 + i64::from(dt.second))
            * NANOS_PER_SECOND)
            + i64::from(dt.nanosecond)
    }

    /// Localizes the parsed date-time to UTC epoch microseconds (`Timestamp(Microsecond, Some("UTC"))`),
    /// honoring any parsed numeric offset or zone before falling back to `default_zone`.
    #[inline]
    pub fn to_utc_micros(&self, default_zone: &SparkTimeZone) -> Result<i64> {
        self.to_utc_ticks(TimeUnit::Microsecond, default_zone)
    }

    /// Localizes the parsed date-time to UTC epoch ticks in `unit`, preserving sub-microsecond
    /// nanoseconds for `TimeUnit::Nanosecond` and wide `i128` spans for `Second`/`Millisecond`.
    pub fn to_utc_ticks(&self, unit: TimeUnit, default_zone: &SparkTimeZone) -> Result<i64> {
        let dt = self.datetime;
        let micros_within_sec = dt.nanosecond / 1_000;
        let sub_micro_nanos = dt.nanosecond % 1_000;
        let local_micros = civil_to_micros_i128(
            dt.year,
            dt.month,
            dt.day,
            dt.hour,
            dt.minute,
            dt.second,
            micros_within_sec,
        )
        .ok_or_else(|| exec_datafusion_err!("[DATETIME_OVERFLOW] parsed datetime out of range"))?;

        let utc_micros_i128: i128 = if let Some(off_secs) = self.offset_secs {
            local_micros
                .checked_sub(i128::from(off_secs) * i128::from(MICROS_PER_SECOND))
                .ok_or_else(|| {
                    exec_datafusion_err!("[DATETIME_OVERFLOW] timestamp offset overflow")
                })?
        } else {
            let zone = self.timezone.as_ref().unwrap_or(default_zone);
            if let Some(utc_us) = zone.local_to_utc_micros_i128_with_options(
                local_micros,
                self.preferred_offset_secs,
                false,
            ) {
                i128::from(utc_us)
            } else if matches!(unit, TimeUnit::Second | TimeUnit::Millisecond) {
                let off_secs = match zone.fixed_offset_secs() {
                    Some(s) => s,
                    None => {
                        let clamped =
                            local_micros.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
                        zone.offset_secs_at_utc_micros(clamped)
                    }
                };
                local_micros
                    .checked_sub(i128::from(off_secs) * i128::from(MICROS_PER_SECOND))
                    .ok_or_else(|| {
                        exec_datafusion_err!("[DATETIME_OVERFLOW] timestamp offset overflow")
                    })?
            } else {
                return Err(exec_datafusion_err!(
                    "[DATETIME_OVERFLOW] parsed timestamp overflows i64 microseconds"
                ));
            }
        };

        let ticks_i128 = match unit {
            TimeUnit::Second => utc_micros_i128.div_euclid(i128::from(MICROS_PER_SECOND)),
            TimeUnit::Millisecond => utc_micros_i128.div_euclid(1_000),
            TimeUnit::Microsecond => utc_micros_i128,
            TimeUnit::Nanosecond => utc_micros_i128
                .checked_mul(i128::from(NANOS_PER_MICRO))
                .and_then(|ns| ns.checked_add(i128::from(sub_micro_nanos)))
                .ok_or_else(|| {
                    exec_datafusion_err!(
                        "[DATETIME_OVERFLOW] parsed timestamp overflows i64 nanoseconds"
                    )
                })?,
        };
        i64::try_from(ticks_i128).map_err(|_| {
            exec_datafusion_err!("[DATETIME_OVERFLOW] parsed timestamp overflows i64 ticks")
        })
    }

    /// Converts the parsed wall-clock date-time to `TIMESTAMP_NTZ` ticks in `unit`.
    /// When `!allow_timezone`, rejects inputs that contained any parsed zone or offset.
    pub fn to_ntz_ticks(&self, unit: TimeUnit, allow_timezone: bool) -> Result<i64> {
        if !allow_timezone && (self.offset_secs.is_some() || self.timezone.is_some()) {
            return Err(exec_datafusion_err!(
                "[CANNOT_PARSE_TIMESTAMP] Cannot parse TIMESTAMP_NTZ with explicit timezone or offset"
            ));
        }
        let dt = self.datetime;
        let days = days_from_civil_i128(dt.year, dt.month, dt.day).ok_or_else(|| {
            exec_datafusion_err!("[DATETIME_OVERFLOW] parsed TIMESTAMP_NTZ date out of range")
        })?;
        let sec_of_day =
            i128::from(dt.hour) * 3_600 + i128::from(dt.minute) * 60 + i128::from(dt.second);
        let ticks_i128 = match unit {
            TimeUnit::Second => days
                .checked_mul(i128::from(SECONDS_PER_DAY))
                .and_then(|s| s.checked_add(sec_of_day)),
            TimeUnit::Millisecond => days
                .checked_mul(i128::from(SECONDS_PER_DAY * MILLIS_PER_SECOND))
                .and_then(|ms| {
                    ms.checked_add(
                        sec_of_day * i128::from(MILLIS_PER_SECOND)
                            + i128::from(dt.nanosecond / 1_000_000),
                    )
                }),
            TimeUnit::Microsecond => civil_to_micros_i128(
                dt.year,
                dt.month,
                dt.day,
                dt.hour,
                dt.minute,
                dt.second,
                dt.nanosecond / 1_000,
            ),
            TimeUnit::Nanosecond => days
                .checked_mul(i128::from(SECONDS_PER_DAY * NANOS_PER_SECOND))
                .and_then(|ns| {
                    ns.checked_add(
                        sec_of_day * i128::from(NANOS_PER_SECOND) + i128::from(dt.nanosecond),
                    )
                }),
        }
        .ok_or_else(|| {
            exec_datafusion_err!("[DATETIME_OVERFLOW] parsed TIMESTAMP_NTZ overflows ticks")
        })?;
        i64::try_from(ticks_i128).map_err(|_| {
            exec_datafusion_err!("[DATETIME_OVERFLOW] parsed TIMESTAMP_NTZ overflows i64 ticks")
        })
    }
}

// ============================================================================
// Retained M4 -> M6 Chrono compatibility shims (used by from_csv / from_json / from_xml until M6)
// ============================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedDateTime {
    pub datetime: NaiveDateTime,
    pub offset: Option<FixedOffset>,
    pub timezone: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct WideParseState {
    era_bc: Option<bool>,
    proleptic_year: Option<i64>,
    year_of_era: Option<i64>,
    iso_year: Option<i64>,
    quarter: Option<u8>,
    month: Option<u8>,
    day: Option<u8>,
    ordinal: Option<u16>,
    iso_week: Option<u8>,
    weekday_mon1: Option<u8>,
    week_of_month: Option<u8>,
    aligned_week_of_month: Option<u8>,
    ampm_is_pm: Option<bool>,
    hour_24: Option<u8>,
    clock_hour_24: Option<u8>,
    hour_of_ampm: Option<u8>,
    clock_hour_of_ampm: Option<u8>,
    minute: Option<u8>,
    second: Option<u8>,
    nanosecond: Option<u32>,
    milli_of_day: Option<u32>,
    nano_of_day: Option<u64>,
    offset_secs: Option<i32>,
    timezone: Option<SparkTimeZone>,
    raw_timezone: Option<String>,
    preferred_offset_secs: Option<i32>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum AdjacentNumericRun {
    #[default]
    None,
    FixedWidth,
    HasVariableWidth,
    HasVariableWidthAcrossOptional,
}

impl AdjacentNumericRun {
    fn include(self, variable_width: bool) -> Self {
        match self {
            Self::HasVariableWidthAcrossOptional => Self::HasVariableWidthAcrossOptional,
            Self::HasVariableWidth if !variable_width => Self::HasVariableWidth,
            _ if variable_width => Self::HasVariableWidth,
            _ => Self::FixedWidth,
        }
    }

    fn cross_optional(self) -> Self {
        match self {
            Self::HasVariableWidth | Self::HasVariableWidthAcrossOptional => {
                Self::HasVariableWidthAcrossOptional
            }
            other => other,
        }
    }
}

impl DateTimeFormat {
    /// Parses `value` into a wide proleptic Gregorian [`WideParsedDateTime`] (`±5.88M` years).
    pub fn parse_wide(&self, value: &str) -> Result<WideParsedDateTime> {
        let mut state = WideParseState::default();
        let (position, _) = parse_items(
            &self.items,
            value,
            0,
            self.locale.data(),
            &mut state,
            AdjacentNumericRun::None,
        )?;
        if position != value.len() {
            return Err(exec_datafusion_err!(
                "datetime value does not match format at byte offset {position}: {value}"
            ));
        }
        state.resolve()
    }

    /// Thin `NaiveDateTime` adapter retained until `M6` migrates `from_csv`/`from_json`/`from_xml`.
    pub fn parse_datetime_value(&self, value: &str) -> Result<ParsedDateTime> {
        let wide = self.parse_wide(value)?;
        let dt = wide.datetime;
        let year_i32 = i32::try_from(dt.year).map_err(|_| {
            exec_datafusion_err!("parsed year {} exceeds Chrono NaiveDate range", dt.year)
        })?;
        let date = NaiveDate::from_ymd_opt(year_i32, u32::from(dt.month), u32::from(dt.day))
            .ok_or_else(|| {
                exec_datafusion_err!(
                    "parsed date {}-{:02}-{:02} exceeds Chrono NaiveDate range",
                    dt.year,
                    dt.month,
                    dt.day
                )
            })?;
        let time = NaiveTime::from_hms_nano_opt(
            u32::from(dt.hour),
            u32::from(dt.minute),
            u32::from(dt.second),
            dt.nanosecond,
        )
        .ok_or_else(|| exec_datafusion_err!("invalid parsed time"))?;
        let offset = wide
            .offset_secs
            .map(|secs| {
                FixedOffset::east_opt(secs)
                    .ok_or_else(|| exec_datafusion_err!("invalid datetime offset seconds: {secs}"))
            })
            .transpose()?;
        Ok(ParsedDateTime {
            datetime: date.and_time(time),
            offset,
            timezone: wide.raw_timezone,
        })
    }

    /// Thin `NaiveDate` adapter retained until `M6` migrates `from_csv`/`from_json`/`from_xml`.
    pub fn parse_date_value(&self, value: &str) -> Result<NaiveDate> {
        Ok(self.parse_datetime_value(value)?.datetime.date())
    }
}

/// Computes the exact digit count required by immediately following adjacent fixed-width numeric
/// items so variable-width fields (`'y'`, `'D'`, `'M'`, `'d'`, `'H'`, `'m'`, `'s'`) do not consume
/// digits needed by trailing fixed-width fields in patterns such as `'yMMdd'` or `'yyyyMMdd'`.
fn trailing_fixed_digits_after(items: &[DateTimeItem], current_idx: usize) -> usize {
    let Some(rest) = items.get(current_idx + 1..) else {
        return 0;
    };
    let mut total = 0usize;
    for item in rest {
        match item {
            DateTimeItem::Field(spec)
                if matches!(
                    spec.style,
                    FieldStyle::Numeric | FieldStyle::LocalizedNumeric
                ) =>
            {
                if let Some(fixed) = fixed_numeric_width(spec) {
                    total += fixed;
                } else {
                    break;
                }
            }
            _ => break,
        }
    }
    total
}

fn fixed_numeric_width(spec: &DateTimeFieldSpec) -> Option<usize> {
    match spec.kind {
        DateTimeField::YearOfEra | DateTimeField::ProlepticYear | DateTimeField::WeekBasedYear => {
            (spec.width >= 2).then_some(spec.width)
        }
        DateTimeField::DayOfYear => (spec.width == 3).then_some(3),
        DateTimeField::MilliOfDay | DateTimeField::NanoOfDay => None,
        _ => (spec.width >= 2).then_some(spec.width),
    }
}

fn field_has_variable_width_in_numeric_run(spec: &DateTimeFieldSpec) -> bool {
    match spec.kind {
        DateTimeField::YearOfEra | DateTimeField::ProlepticYear | DateTimeField::WeekBasedYear => {
            spec.width != 2
        }
        DateTimeField::DayOfYear => spec.width < 3,
        _ => spec.width == 1,
    }
}

fn parse_items(
    items: &[DateTimeItem],
    value: &str,
    mut position: usize,
    locale: &LocaleData,
    state: &mut WideParseState,
    mut adjacent_numeric_run: AdjacentNumericRun,
) -> Result<(usize, AdjacentNumericRun)> {
    for (idx, item) in items.iter().enumerate() {
        match item {
            DateTimeItem::Literal(literal) => {
                position = consume_literal(value, position, literal)?;
                adjacent_numeric_run = AdjacentNumericRun::None;
            }
            DateTimeItem::Field(field_spec) => {
                let reserve = trailing_fixed_digits_after(items, idx);
                position = parse_field_spec(field_spec, value, position, locale, reserve, state)?;
                if matches!(
                    field_spec.style,
                    FieldStyle::Numeric | FieldStyle::LocalizedNumeric
                ) {
                    adjacent_numeric_run = adjacent_numeric_run
                        .include(field_has_variable_width_in_numeric_run(field_spec));
                } else {
                    adjacent_numeric_run = AdjacentNumericRun::None;
                }
            }
            DateTimeItem::Fraction(fraction_spec) => {
                if adjacent_numeric_run == AdjacentNumericRun::HasVariableWidthAcrossOptional
                    || (adjacent_numeric_run == AdjacentNumericRun::HasVariableWidth
                        && fraction_spec.min_width < fraction_spec.max_width)
                {
                    return Err(exec_datafusion_err!(
                        "seconds fraction is ambiguous after a variable-width numeric datetime field"
                    ));
                }
                position = parse_fraction_spec(fraction_spec, value, position, state)?;
                adjacent_numeric_run = AdjacentNumericRun::None;
            }
            DateTimeItem::Zone(zone_spec) => {
                position = parse_zone_spec(zone_spec, value, position, state)?;
                adjacent_numeric_run = AdjacentNumericRun::None;
            }
            DateTimeItem::Optional(nested) => {
                let snapshot = state.clone();
                match parse_items(nested, value, position, locale, state, adjacent_numeric_run) {
                    Ok((next, next_numeric_run)) => {
                        position = next;
                        adjacent_numeric_run = next_numeric_run.cross_optional();
                    }
                    Err(_) => {
                        *state = snapshot;
                        adjacent_numeric_run = adjacent_numeric_run.cross_optional();
                    }
                }
            }
        }
    }
    Ok((position, adjacent_numeric_run))
}

/// UTF-8-safe case-insensitive prefix matcher returning the exact new byte offset in `value`
/// accumulated from `value_char.len_utf8()` (never `expected.len()`).
fn consume_ignore_case(value: &str, position: usize, expected: &str) -> Option<usize> {
    let tail = value.get(position..)?;
    let mut value_chars = tail.chars();
    let mut consumed_bytes = 0usize;
    for exp_char in expected.chars() {
        let val_char = value_chars.next()?;
        let matched = if val_char.is_ascii() && exp_char.is_ascii() {
            val_char.eq_ignore_ascii_case(&exp_char)
        } else {
            val_char.to_lowercase().eq(exp_char.to_lowercase())
        };
        if !matched {
            return None;
        }
        consumed_bytes += val_char.len_utf8();
    }
    Some(position + consumed_bytes)
}

fn consume_literal(value: &str, position: usize, literal: &str) -> Result<usize> {
    consume_ignore_case(value, position, literal).ok_or_else(|| {
        exec_datafusion_err!("expected datetime literal '{literal}' at byte offset {position}")
    })
}

fn number_bounds(count: usize, natural_max: usize) -> (usize, usize) {
    if count == 1 {
        (1, natural_max)
    } else {
        (count, count)
    }
}

/// Parses an unsigned base-10 integer in `u64` within `(min_digits, max_digits)` using checked
/// arithmetic and zero unchecked string slicing.
fn parse_number(
    value: &str,
    position: usize,
    bounds: (usize, usize),
    reserve_trailing_digits: usize,
) -> Result<(usize, u64)> {
    let (min_digits, mut max_digits) = bounds;
    let bytes = value.as_bytes();
    let Some(tail) = bytes.get(position..) else {
        return Err(exec_datafusion_err!(
            "expected numeric datetime field at byte offset {position}"
        ));
    };
    if reserve_trailing_digits > 0 && min_digits < max_digits {
        let total_run = tail.iter().take_while(|b| b.is_ascii_digit()).count();
        if total_run > reserve_trailing_digits {
            max_digits = max_digits.min(total_run - reserve_trailing_digits);
        }
    }

    let mut acc = 0u64;
    let mut digits = 0usize;
    for &b in tail {
        if !b.is_ascii_digit() || digits == max_digits {
            break;
        }
        acc = acc
            .checked_mul(10)
            .and_then(|v| v.checked_add(u64::from(b - b'0')))
            .ok_or_else(|| {
                exec_datafusion_err!("numeric datetime field overflows u64 at offset {position}")
            })?;
        digits += 1;
    }
    if digits < min_digits {
        return Err(exec_datafusion_err!(
            "expected at least {min_digits} digits at byte offset {position}"
        ));
    }
    Ok((position + digits, acc))
}

/// Parses a year field according to `spec.width`, `spec.sign_style`, and `is_year_of_era`:
/// - `'yy'` (`SignStyle::Never`): unsigned `2` digits -> `2000 + yy` (rejects `'+'`/`'-'`).
/// - `'yyyy'..'yyyyyy'` (`SignStyle::ExceedsPad`):
///   - `'+'` requires `(width + 1)..=7` digits (`+10000` under `'yyyy'`);
///   - `'-'` (only when `!is_year_of_era`) allows `width..=7` digits (`-0001`, `-10000`), rejecting `-0`;
///   - unsigned requires `(width, width)` digits (`2024`, `0000`).
/// - `'y'` / `'yyy'` (`SignStyle::Normal` or `SignStyle::NotNegative`):
///   - `'-'` (only under `SignStyle::Normal`) allows `width..=7` digits, rejecting `-0`;
///   - `'+'` is rejected in strict mode;
///   - unsigned allows `(1, 7)` for `'y'` and `(3, 3)` for `'yyy'`.
fn parse_year_number(
    value: &str,
    position: usize,
    width: usize,
    sign_style: SignStyle,
    is_year_of_era: bool,
    reserve_trailing_digits: usize,
) -> Result<(usize, i64)> {
    let first_byte = value.as_bytes().get(position).copied();
    match sign_style {
        SignStyle::Never => {
            if matches!(first_byte, Some(b'+' | b'-')) {
                return Err(exec_datafusion_err!(
                    "unexpected sign for 2-digit year at byte offset {position}"
                ));
            }
            let (next, raw) = parse_number(value, position, (2, 2), 0)?;
            let yr = i64::try_from(raw)
                .ok()
                .and_then(|y| 2_000_i64.checked_add(y))
                .ok_or_else(|| exec_datafusion_err!("year overflow"))?;
            Ok((next, yr))
        }
        SignStyle::ExceedsPad => match first_byte {
            Some(b'+') => {
                let min_d = width + 1;
                let max_d = 7.max(min_d);
                let (next, raw) =
                    parse_number(value, position + 1, (min_d, max_d), reserve_trailing_digits)?;
                if raw == 0 {
                    return Err(exec_datafusion_err!("+0 year is invalid in strict mode"));
                }
                let yr = i64::try_from(raw).map_err(|_| exec_datafusion_err!("year overflow"))?;
                Ok((next, yr))
            }
            Some(b'-') if !is_year_of_era => {
                let max_d = 7.max(width);
                let (next, raw) =
                    parse_number(value, position + 1, (width, max_d), reserve_trailing_digits)?;
                if raw == 0 {
                    return Err(exec_datafusion_err!("-0 year is invalid in strict mode"));
                }
                let yr = i64::try_from(raw)
                    .ok()
                    .and_then(i64::checked_neg)
                    .ok_or_else(|| exec_datafusion_err!("year overflow"))?;
                Ok((next, yr))
            }
            Some(b'-') => Err(exec_datafusion_err!(
                "negative YearOfEra is invalid at byte offset {position}"
            )),
            _ => {
                let (next, raw) = parse_number(value, position, (width, width), 0)?;
                let yr = i64::try_from(raw).map_err(|_| exec_datafusion_err!("year overflow"))?;
                Ok((next, yr))
            }
        },
        SignStyle::Normal | SignStyle::NotNegative | SignStyle::Always => match first_byte {
            Some(b'+') if sign_style == SignStyle::Always => {
                let bounds = if width == 1 { (1, 7) } else { (width, width) };
                let (next, raw) =
                    parse_number(value, position + 1, bounds, reserve_trailing_digits)?;
                let yr = i64::try_from(raw).map_err(|_| exec_datafusion_err!("year overflow"))?;
                Ok((next, yr))
            }
            Some(b'+') => Err(exec_datafusion_err!(
                "unexpected '+' sign for year at byte offset {position}"
            )),
            Some(b'-') if sign_style != SignStyle::NotNegative && !is_year_of_era => {
                let max_d = 7.max(width);
                let (next, raw) =
                    parse_number(value, position + 1, (width, max_d), reserve_trailing_digits)?;
                if raw == 0 {
                    return Err(exec_datafusion_err!("-0 year is invalid in strict mode"));
                }
                let yr = i64::try_from(raw)
                    .ok()
                    .and_then(i64::checked_neg)
                    .ok_or_else(|| exec_datafusion_err!("year overflow"))?;
                Ok((next, yr))
            }
            Some(b'-') => Err(exec_datafusion_err!(
                "negative year is not allowed at byte offset {position}"
            )),
            _ => {
                let bounds = if width == 1 { (1, 7) } else { (width, width) };
                let (next, raw) = parse_number(value, position, bounds, reserve_trailing_digits)?;
                let yr = i64::try_from(raw).map_err(|_| exec_datafusion_err!("year overflow"))?;
                Ok((next, yr))
            }
        },
    }
}

fn parse_quarter(
    value: &str,
    position: usize,
    count: usize,
    locale: &LocaleData,
    state: &mut WideParseState,
) -> Result<usize> {
    let (next, quarter) = match count {
        1 | 2 => {
            let start = consume_ignore_case(value, position, "Q").unwrap_or(position);
            parse_number(value, start, number_bounds(count, 1), 0)?
        }
        3 => {
            let after_q = consume_literal(value, position, "Q")?;
            let (next, quarter) = parse_number(value, after_q, (1, 1), 0)?;
            (next, quarter)
        }
        4 => parse_text(value, position, &locale.quarters_full)
            .map(|(next, index)| (next, (index + 1) as u64))?,
        5 => parse_number(value, position, (1, 1), 0)?,
        _ => return internal_err!("invalid quarter pattern width: {count}"),
    };
    if !(1..=4).contains(&quarter) {
        return Err(exec_datafusion_err!("invalid quarter: {quarter}"));
    }
    state.set_quarter(quarter as u8)?;
    Ok(next)
}

fn parse_fraction(
    value: &str,
    position: usize,
    min_width: usize,
    max_width: usize,
) -> Result<(usize, u32)> {
    let max_width = max_width.min(9);
    let (next, fraction) = parse_number(value, position, (min_width, max_width), 0)?;
    let digits = next - position;
    let scale = 9usize.saturating_sub(digits);
    let scaled = (fraction as u32)
        .checked_mul(10u32.pow(scale as u32))
        .ok_or_else(|| exec_datafusion_err!("fraction overflow"))?;
    Ok((next, scaled))
}

fn parse_era(
    value: &str,
    position: usize,
    style: FieldStyle,
    locale: &LocaleData,
    state: &mut WideParseState,
) -> Result<usize> {
    let [bc, ad] = match style {
        FieldStyle::TextShort => locale.eras_short,
        FieldStyle::TextFull => locale.eras_full,
        FieldStyle::TextNarrow => locale.eras_narrow,
        _ => {
            return Err(exec_datafusion_err!(
                "unsupported datetime era field style: {style:?}"
            ));
        }
    };
    let candidates = [(bc, true), (ad, false)];
    candidates
        .iter()
        .filter_map(|(text, is_bc)| {
            consume_ignore_case(value, position, text).map(|next| (next, *is_bc))
        })
        .max_by_key(|(next, _)| *next)
        .ok_or_else(|| exec_datafusion_err!("expected era text at byte offset {position}"))
        .and_then(|(next, is_bc)| {
            state.set_era_bc(is_bc)?;
            Ok(next)
        })
}

fn parse_month(
    value: &str,
    position: usize,
    count: usize,
    locale: &LocaleData,
    reserve_trailing_digits: usize,
    state: &mut WideParseState,
) -> Result<usize> {
    if count <= 2 {
        let (next, month) = parse_number(
            value,
            position,
            number_bounds(count, 2),
            reserve_trailing_digits,
        )?;
        if !(1..=12).contains(&month) {
            return Err(exec_datafusion_err!("invalid month: {month}"));
        }
        state.set_month(month as u8)?;
        return Ok(next);
    }
    let choices: &[&str] = if count == 3 {
        &locale.months_short
    } else {
        &locale.months_full
    };
    let (next, index) = parse_text(value, position, choices)?;
    state.set_month((index + 1) as u8)?;
    Ok(next)
}

fn parse_weekday_text(
    value: &str,
    position: usize,
    count: usize,
    locale: &LocaleData,
    state: &mut WideParseState,
) -> Result<usize> {
    let choices: &[&str] = if count == 4 {
        &locale.weekdays_full
    } else {
        &locale.weekdays_short
    };
    let (next, index) = parse_text(value, position, choices)?;
    state.set_weekday_mon1((index + 1) as u8)?;
    Ok(next)
}

fn parse_am_pm(
    value: &str,
    position: usize,
    locale: &LocaleData,
    state: &mut WideParseState,
) -> Result<usize> {
    let [am, pm] = locale.am_pm;
    if let Some(next) = consume_ignore_case(value, position, am) {
        state.set_ampm(false)?;
        Ok(next)
    } else if let Some(next) = consume_ignore_case(value, position, pm) {
        state.set_ampm(true)?;
        Ok(next)
    } else {
        Err(exec_datafusion_err!(
            "expected AM/PM marker at byte offset {position}"
        ))
    }
}

fn parse_text(value: &str, position: usize, choices: &[&str]) -> Result<(usize, usize)> {
    choices
        .iter()
        .enumerate()
        .filter_map(|(index, choice)| {
            consume_ignore_case(value, position, choice).map(|next| (next, index))
        })
        .max_by_key(|(next, _)| *next)
        .ok_or_else(|| exec_datafusion_err!("expected datetime text at byte offset {position}"))
}

fn parse_offset(value: &str, position: usize, count: usize, zero_z: bool) -> Result<(usize, i32)> {
    if zero_z && matches!(value.as_bytes().get(position), Some(b'Z' | b'z')) {
        return Ok((position + 1, 0));
    }
    parse_iso_offset(value, position, count)
}

fn parse_iso_offset(value: &str, position: usize, count: usize) -> Result<(usize, i32)> {
    let sign = parse_offset_sign(value, position)?;
    let (mut next, hours) = parse_number(value, position + 1, (2, 2), 0)?;
    let mut minutes = 0u64;
    let mut seconds = 0u64;

    match count {
        1 => {
            if matches!(value.as_bytes().get(next), Some(b'0'..=b'9')) {
                (next, minutes) = parse_number(value, next, (2, 2), 0)?;
            }
        }
        2 => (next, minutes) = parse_number(value, next, (2, 2), 0)?,
        3 => {
            next = consume_literal(value, next, ":")?;
            (next, minutes) = parse_number(value, next, (2, 2), 0)?;
        }
        4 => {
            (next, minutes) = parse_number(value, next, (2, 2), 0)?;
            if matches!(value.as_bytes().get(next), Some(b'0'..=b'9')) {
                (next, seconds) = parse_number(value, next, (2, 2), 0)?;
            }
        }
        5 => {
            next = consume_literal(value, next, ":")?;
            (next, minutes) = parse_number(value, next, (2, 2), 0)?;
            if value.as_bytes().get(next) == Some(&b':') {
                next += 1;
                (next, seconds) = parse_number(value, next, (2, 2), 0)?;
            }
        }
        _ => return internal_err!("invalid ISO offset pattern width: {count}"),
    }

    offset_secs_from_components(sign, hours, minutes, seconds).map(|secs| (next, secs))
}

fn parse_localized_offset(value: &str, position: usize) -> Result<(usize, i32)> {
    let Some(next) = consume_ignore_case(value, position, "GMT") else {
        return Err(exec_datafusion_err!(
            "expected localized offset at byte offset {position}"
        ));
    };
    if !matches!(value.as_bytes().get(next), Some(b'+' | b'-')) {
        return Ok((next, 0));
    }
    let sign = parse_offset_sign(value, next)?;
    let (mut pos, hours) = parse_number(value, next + 1, (1, 2), 0)?;
    let mut minutes = 0u64;
    let mut seconds = 0u64;
    if value.as_bytes().get(pos) == Some(&b':') {
        (pos, minutes) = parse_number(value, pos + 1, (2, 2), 0)?;
        if value.as_bytes().get(pos) == Some(&b':') {
            (pos, seconds) = parse_number(value, pos + 1, (2, 2), 0)?;
        }
    } else if matches!(value.as_bytes().get(pos), Some(b'0'..=b'9')) {
        (pos, minutes) = parse_number(value, pos, (2, 2), 0)?;
        if matches!(value.as_bytes().get(pos), Some(b'0'..=b'9')) {
            (pos, seconds) = parse_number(value, pos, (2, 2), 0)?;
        }
    }
    offset_secs_from_components(sign, hours, minutes, seconds).map(|secs| (pos, secs))
}

fn parse_rfc822_offset(value: &str, position: usize) -> Result<(usize, i32)> {
    let sign = parse_offset_sign(value, position)?;
    let (next_h, hours) = parse_number(value, position + 1, (2, 2), 0)?;
    let (mut next, minutes) = parse_number(value, next_h, (2, 2), 0)?;
    let mut seconds = 0u64;
    if matches!(value.as_bytes().get(next), Some(b'0'..=b'9'))
        && matches!(value.as_bytes().get(next + 1), Some(b'0'..=b'9'))
    {
        (next, seconds) = parse_number(value, next, (2, 2), 0)?;
    }
    offset_secs_from_components(sign, hours, minutes, seconds).map(|secs| (next, secs))
}

fn parse_offset_sign(value: &str, position: usize) -> Result<i32> {
    match value.as_bytes().get(position) {
        Some(b'+') => Ok(1),
        Some(b'-') => Ok(-1),
        _ => Err(exec_datafusion_err!(
            "expected offset sign at byte offset {position}"
        )),
    }
}

fn offset_secs_from_components(sign: i32, hours: u64, minutes: u64, seconds: u64) -> Result<i32> {
    if minutes >= 60 {
        return Err(exec_datafusion_err!(
            "invalid datetime offset minute component: {minutes}"
        ));
    }
    if seconds >= 60 {
        return Err(exec_datafusion_err!(
            "invalid datetime offset second component: {seconds}"
        ));
    }
    if hours > 18 || (hours == 18 && (minutes != 0 || seconds != 0)) {
        return Err(exec_datafusion_err!(
            "datetime offset exceeds the valid range of -18:00 to +18:00"
        ));
    }
    let total = (hours * 3_600 + minutes * 60 + seconds) as i32;
    Ok(sign * total)
}

/// Sorted longest-first table of CLDR / OpenJDK English full zone names accepted by `'z'`/`'zzzz'`.
const LONG_ZONE_NAMES: &[(&str, &str, Option<i32>)] = &[
    (
        "Australian Central Daylight Time",
        "Australia/Adelaide",
        Some(10 * 3_600 + 1_800),
    ),
    (
        "Australian Central Standard Time",
        "Australia/Adelaide",
        Some(9 * 3_600 + 1_800),
    ),
    (
        "Australian Eastern Daylight Time",
        "Australia/Sydney",
        Some(11 * 3_600),
    ),
    (
        "Australian Eastern Standard Time",
        "Australia/Sydney",
        Some(10 * 3_600),
    ),
    (
        "Australian Western Standard Time",
        "Australia/Perth",
        Some(8 * 3_600),
    ),
    (
        "Central European Standard Time",
        "Europe/Paris",
        Some(3_600),
    ),
    (
        "Eastern European Standard Time",
        "Europe/Bucharest",
        Some(2 * 3_600),
    ),
    (
        "Hawaii-Aleutian Daylight Time",
        "Pacific/Honolulu",
        Some(-9 * 3_600),
    ),
    (
        "Hawaii-Aleutian Standard Time",
        "Pacific/Honolulu",
        Some(-10 * 3_600),
    ),
    ("Western European Standard Time", "Europe/Lisbon", Some(0)),
    (
        "Central European Summer Time",
        "Europe/Paris",
        Some(2 * 3_600),
    ),
    (
        "Eastern European Summer Time",
        "Europe/Bucharest",
        Some(3 * 3_600),
    ),
    ("Western European Summer Time", "Europe/Lisbon", Some(3_600)),
    ("Coordinated Universal Time", "UTC", None),
    (
        "Newfoundland Daylight Time",
        "America/St_Johns",
        Some(-2 * 3_600 - 1_800),
    ),
    (
        "Newfoundland Standard Time",
        "America/St_Johns",
        Some(-3 * 3_600 - 1_800),
    ),
    (
        "New Zealand Daylight Time",
        "Pacific/Auckland",
        Some(13 * 3_600),
    ),
    (
        "New Zealand Standard Time",
        "Pacific/Auckland",
        Some(12 * 3_600),
    ),
    ("Hong Kong Standard Time", "Asia/Hong_Kong", None),
    ("Singapore Standard Time", "Asia/Singapore", None),
    (
        "Atlantic Daylight Time",
        "America/Halifax",
        Some(-3 * 3_600),
    ),
    (
        "Atlantic Standard Time",
        "America/Halifax",
        Some(-4 * 3_600),
    ),
    ("Mountain Daylight Time", "America/Denver", Some(-6 * 3_600)),
    ("Mountain Standard Time", "America/Denver", Some(-7 * 3_600)),
    ("Pakistan Standard Time", "Asia/Karachi", None),
    ("Central Daylight Time", "America/Chicago", Some(-5 * 3_600)),
    ("Central Standard Time", "America/Chicago", Some(-6 * 3_600)),
    (
        "Eastern Daylight Time",
        "America/New_York",
        Some(-4 * 3_600),
    ),
    (
        "Eastern Standard Time",
        "America/New_York",
        Some(-5 * 3_600),
    ),
    (
        "Pacific Daylight Time",
        "America/Los_Angeles",
        Some(-7 * 3_600),
    ),
    (
        "Pacific Standard Time",
        "America/Los_Angeles",
        Some(-8 * 3_600),
    ),
    (
        "Alaska Daylight Time",
        "America/Anchorage",
        Some(-8 * 3_600),
    ),
    (
        "Alaska Standard Time",
        "America/Anchorage",
        Some(-9 * 3_600),
    ),
    ("Israel Daylight Time", "Asia/Jerusalem", Some(3 * 3_600)),
    ("Israel Standard Time", "Asia/Jerusalem", Some(2 * 3_600)),
    ("Korean Standard Time", "Asia/Seoul", None),
    ("Moscow Standard Time", "Europe/Moscow", None),
    ("British Summer Time", "Europe/London", Some(3_600)),
    ("China Standard Time", "Asia/Shanghai", None),
    ("Greenwich Mean Time", "GMT", None),
    ("India Standard Time", "Asia/Kolkata", None),
    ("Irish Standard Time", "Europe/Dublin", Some(3_600)),
    ("Japan Standard Time", "Asia/Tokyo", None),
    ("Pitcairn Time", "SystemV/PST8", None),
    ("Gambier Time", "SystemV/YST9", None),
];

/// Maps `'z'`/`'zzzz'` zone abbreviations (including daylight abbreviations not in `ZoneId.SHORT_IDS`)
/// to `(canonical_zone_id, preferred_offset_secs)`.
fn map_zone_abbreviation(abbr: &str) -> Option<(&'static str, Option<i32>)> {
    match abbr {
        "UTC" | "UCT" | "GMT" | "UT" | "Z" => Some(("UTC", None)),
        "PST" => Some(("America/Los_Angeles", Some(-8 * 3_600))),
        "PDT" => Some(("America/Los_Angeles", Some(-7 * 3_600))),
        "EST" => Some(("America/New_York", Some(-5 * 3_600))),
        "EDT" => Some(("America/New_York", Some(-4 * 3_600))),
        "CST" => Some(("America/Chicago", Some(-6 * 3_600))),
        "CDT" => Some(("America/Chicago", Some(-5 * 3_600))),
        "MST" => Some(("America/Denver", Some(-7 * 3_600))),
        "MDT" => Some(("America/Denver", Some(-6 * 3_600))),
        "AKST" => Some(("America/Anchorage", Some(-9 * 3_600))),
        "AKDT" => Some(("America/Anchorage", Some(-8 * 3_600))),
        "HST" => Some(("Pacific/Honolulu", Some(-10 * 3_600))),
        "HDT" => Some(("Pacific/Honolulu", Some(-9 * 3_600))),
        "AST" => Some(("America/Halifax", Some(-4 * 3_600))),
        "ADT" => Some(("America/Halifax", Some(-3 * 3_600))),
        "NDT" => Some(("America/St_Johns", Some(-2 * 3_600 - 1_800))),
        "BST" => Some(("Europe/London", Some(3_600))),
        "CET" => Some(("Europe/Paris", Some(3_600))),
        "CEST" => Some(("Europe/Paris", Some(2 * 3_600))),
        "EET" => Some(("Europe/Bucharest", Some(2 * 3_600))),
        "EEST" => Some(("Europe/Bucharest", Some(3 * 3_600))),
        "WET" => Some(("Europe/Lisbon", Some(0))),
        "WEST" => Some(("Europe/Lisbon", Some(3_600))),
        "MSK" => Some(("Europe/Moscow", None)),
        "IST" => Some(("Asia/Kolkata", None)),
        "IDT" => Some(("Asia/Jerusalem", Some(3 * 3_600))),
        "JST" => Some(("Asia/Tokyo", None)),
        "KST" => Some(("Asia/Seoul", None)),
        "HKT" => Some(("Asia/Hong_Kong", None)),
        "SGT" => Some(("Asia/Singapore", None)),
        "PKT" => Some(("Asia/Karachi", None)),
        "AEST" => Some(("Australia/Sydney", Some(10 * 3_600))),
        "AEDT" => Some(("Australia/Sydney", Some(11 * 3_600))),
        "ACST" => Some(("Australia/Adelaide", Some(9 * 3_600 + 1_800))),
        "ACDT" => Some(("Australia/Adelaide", Some(10 * 3_600 + 1_800))),
        "AWST" => Some(("Australia/Perth", Some(8 * 3_600))),
        "NZST" => Some(("Pacific/Auckland", Some(12 * 3_600))),
        "NZDT" => Some(("Pacific/Auckland", Some(13 * 3_600))),
        "BRT" => Some(("America/Sao_Paulo", None)),
        "ART" => Some(("America/Argentina/Buenos_Aires", None)),
        "CAT" => Some(("Africa/Harare", None)),
        "EAT" => Some(("Africa/Addis_Ababa", None)),
        "WAT" => Some(("Africa/Lagos", None)),
        "SAST" => Some(("Africa/Johannesburg", None)),
        _ => None,
    }
}

/// Scans a signed numeric offset suffix (`±h`, `±hh`, `±hhmm`, `±hhmmss`, `±h:mm`, `±hh:mm`,
/// `±h:mm:ss`, `±hh:mm:ss`) without swallowing unrelated trailing `:`.
fn scan_signed_offset_token(value: &str, position: usize) -> Option<usize> {
    let bytes = value.as_bytes();
    if !matches!(bytes.get(position), Some(b'+' | b'-')) {
        return None;
    }
    let mut pos = position + 1;
    let h_digits = bytes
        .get(pos..)?
        .iter()
        .take(2)
        .take_while(|b| b.is_ascii_digit())
        .count();
    if h_digits == 0 {
        return None;
    }
    pos += h_digits;
    if bytes.get(pos) == Some(&b':')
        && bytes.get(pos + 1).is_some_and(u8::is_ascii_digit)
        && bytes.get(pos + 2).is_some_and(u8::is_ascii_digit)
    {
        pos += 3;
        if bytes.get(pos) == Some(&b':')
            && bytes.get(pos + 1).is_some_and(u8::is_ascii_digit)
            && bytes.get(pos + 2).is_some_and(u8::is_ascii_digit)
        {
            pos += 3;
        }
        return Some(pos);
    }
    let rem_digits = bytes
        .get(pos..)?
        .iter()
        .take(4)
        .take_while(|b| b.is_ascii_digit())
        .count();
    if rem_digits == 2 || rem_digits == 4 {
        pos += rem_digits;
    }
    Some(pos)
}

fn parse_zone_id_or_name(
    value: &str,
    position: usize,
    allow_abbreviations: bool,
    state: &mut WideParseState,
) -> Result<usize> {
    if allow_abbreviations {
        for &(long_name, canonical_id, preferred_offset) in LONG_ZONE_NAMES {
            if let Some(next) = consume_ignore_case(value, position, long_name) {
                let tz =
                    SparkTimeZone::parse(canonical_id).map_err(|e| exec_datafusion_err!("{e}"))?;
                state.timezone = Some(tz);
                state.raw_timezone = Some(canonical_id.to_string());
                state.preferred_offset_secs = preferred_offset;
                return Ok(next);
            }
        }
    }

    let Some(tail) = value.get(position..) else {
        return Err(exec_datafusion_err!(
            "expected timezone at byte offset {position}"
        ));
    };

    // Pure signed offset (`+08:00`, `-05:30:45`, `+0800`, etc.)
    if let Some(next) = scan_signed_offset_token(value, position)
        && let Some(token) = value.get(position..next)
        && let Ok(SparkTimeZone::FixedOffset(secs)) = SparkTimeZone::parse(token)
    {
        state.set_offset_secs(secs)?;
        state.timezone = Some(SparkTimeZone::FixedOffset(secs));
        state.raw_timezone = Some(token.to_string());
        return Ok(next);
    }

    // Prefixed offset (`UTC+08:00`, `GMT+05:30:45`, `UT-04:00`)
    for prefix in ["UTC", "GMT", "UT"] {
        if let Some(after_prefix) = consume_ignore_case(value, position, prefix)
            && let Some(next) = scan_signed_offset_token(value, after_prefix)
            && let Some(off_str) = value.get(after_prefix..next)
        {
            let normalized = format!("{prefix}{off_str}");
            if let Ok(SparkTimeZone::FixedOffset(secs)) = SparkTimeZone::parse(&normalized) {
                state.set_offset_secs(secs)?;
                state.timezone = Some(SparkTimeZone::FixedOffset(secs));
                state.raw_timezone = Some(normalized);
                return Ok(next);
            }
        }
    }

    // Region / short-ID / abbreviation token (`America/New_York`, `SystemV/PST8PDT`, `PDT`, `UTC`, `Z`)
    let mut token_len = 0usize;
    for ch in tail.chars() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '/' | '_' | '-' | '+') {
            token_len += ch.len_utf8();
        } else {
            break;
        }
    }
    if token_len == 0 {
        return Err(exec_datafusion_err!(
            "expected timezone name at byte offset {position}"
        ));
    }
    let next = position + token_len;
    let Some(token) = value.get(position..next) else {
        return Err(exec_datafusion_err!(
            "invalid UTF-8 boundary in timezone at byte offset {position}"
        ));
    };

    if allow_abbreviations
        && let Some((canonical_id, preferred_offset)) = map_zone_abbreviation(token)
    {
        let tz = SparkTimeZone::parse(canonical_id).map_err(|e| exec_datafusion_err!("{e}"))?;
        state.timezone = Some(tz);
        state.raw_timezone = Some(canonical_id.to_string());
        state.preferred_offset_secs = preferred_offset;
        return Ok(next);
    }

    let tz = SparkTimeZone::parse(token).map_err(|e| exec_datafusion_err!("{e}"))?;
    let canonical_raw = if token == "GMT" {
        "UTC".to_string()
    } else {
        token.to_string()
    };
    state.timezone = Some(tz);
    state.raw_timezone = Some(canonical_raw);
    state.preferred_offset_secs = None;
    Ok(next)
}

fn parse_week_of_month_field(
    value: &str,
    position: usize,
    count: usize,
    reserve_trailing_digits: usize,
    state: &mut WideParseState,
) -> Result<usize> {
    let (next, week) = parse_number(
        value,
        position,
        number_bounds(count, 1),
        reserve_trailing_digits,
    )?;
    if !(1..=5).contains(&week) {
        return Err(exec_datafusion_err!("invalid week-of-month: {week}"));
    }
    state.set_week_of_month(week as u8)?;
    Ok(next)
}

fn parse_aligned_week_of_month_field(
    value: &str,
    position: usize,
    count: usize,
    reserve_trailing_digits: usize,
    state: &mut WideParseState,
) -> Result<usize> {
    let (next, week) = parse_number(
        value,
        position,
        number_bounds(count, 1),
        reserve_trailing_digits,
    )?;
    if !(1..=7).contains(&week) {
        return Err(exec_datafusion_err!(
            "invalid aligned week-of-month: {week}"
        ));
    }
    state.set_aligned_week_of_month(week as u8)?;
    Ok(next)
}

fn set_consistent<T: Copy + PartialEq + std::fmt::Display>(
    slot: &mut Option<T>,
    new_val: T,
    field_name: &str,
) -> Result<()> {
    if let Some(existing) = *slot {
        if existing != new_val {
            return Err(exec_datafusion_err!(
                "conflicting parsed values for {field_name}: {existing} vs {new_val}"
            ));
        }
    } else {
        *slot = Some(new_val);
    }
    Ok(())
}

fn resolve_iso_week_date(iso_year: i64, iso_week: u8, iso_dow_mon1: u8) -> Result<(i64, u8, u8)> {
    if !(1..=53).contains(&iso_week) || !(1..=7).contains(&iso_dow_mon1) {
        return Err(exec_datafusion_err!(
            "invalid ISO week date {iso_year}-W{iso_week}-{iso_dow_mon1}"
        ));
    }
    let jan4 = days_from_civil_i128(iso_year, 1, 4)
        .ok_or_else(|| exec_datafusion_err!("ISO year {iso_year} out of range"))?;
    let jan4_dow0 = (jan4.rem_euclid(7) + 3).rem_euclid(7);
    let week1_mon = jan4 - jan4_dow0;
    let target_days = week1_mon + i128::from(iso_week - 1) * 7 + i128::from(iso_dow_mon1 - 1);
    let (y, m, d) = civil_from_days_i128(target_days)
        .ok_or_else(|| exec_datafusion_err!("resolved ISO week date out of range"))?;
    if iso_week == 53 {
        let thursday = week1_mon + i128::from(iso_week - 1) * 7 + 3;
        let (thu_year, _, _) = civil_from_days_i128(thursday)
            .ok_or_else(|| exec_datafusion_err!("ISO week check out of range"))?;
        if thu_year != iso_year {
            return Err(exec_datafusion_err!(
                "ISO year {iso_year} does not have 53 weeks"
            ));
        }
    }
    Ok((y, m, d))
}

impl WideParseState {
    fn set_era_bc(&mut self, v: bool) -> Result<()> {
        set_consistent(&mut self.era_bc, v, "Era")
    }
    fn set_proleptic_year(&mut self, v: i64) -> Result<()> {
        set_consistent(&mut self.proleptic_year, v, "Year")
    }
    fn set_year_of_era(&mut self, v: i64) -> Result<()> {
        if v < 1 {
            return Err(exec_datafusion_err!(
                "Invalid value for YearOfEra (must be >= 1): {v}"
            ));
        }
        set_consistent(&mut self.year_of_era, v, "YearOfEra")
    }
    fn set_iso_year(&mut self, v: i64) -> Result<()> {
        set_consistent(&mut self.iso_year, v, "WeekBasedYear")
    }
    fn set_quarter(&mut self, v: u8) -> Result<()> {
        set_consistent(&mut self.quarter, v, "QuarterOfYear")
    }
    fn set_month(&mut self, v: u8) -> Result<()> {
        set_consistent(&mut self.month, v, "MonthOfYear")
    }
    fn set_day(&mut self, v: u8) -> Result<()> {
        set_consistent(&mut self.day, v, "DayOfMonth")
    }
    fn set_ordinal(&mut self, v: u16) -> Result<()> {
        set_consistent(&mut self.ordinal, v, "DayOfYear")
    }
    fn set_iso_week(&mut self, v: u8) -> Result<()> {
        set_consistent(&mut self.iso_week, v, "WeekOfWeekBasedYear")
    }
    fn set_weekday_mon1(&mut self, v: u8) -> Result<()> {
        set_consistent(&mut self.weekday_mon1, v, "DayOfWeek")
    }
    fn set_week_of_month(&mut self, v: u8) -> Result<()> {
        set_consistent(&mut self.week_of_month, v, "WeekOfMonth")
    }
    fn set_aligned_week_of_month(&mut self, v: u8) -> Result<()> {
        set_consistent(&mut self.aligned_week_of_month, v, "AlignedWeekOfMonth")
    }
    fn set_ampm(&mut self, is_pm: bool) -> Result<()> {
        set_consistent(&mut self.ampm_is_pm, is_pm, "AmPmOfDay")
    }
    fn set_hour_24(&mut self, v: u8) -> Result<()> {
        set_consistent(&mut self.hour_24, v, "HourOfDay")
    }
    fn set_clock_hour_24(&mut self, v: u8) -> Result<()> {
        set_consistent(&mut self.clock_hour_24, v, "ClockHourOfDay")
    }
    fn set_hour_of_ampm(&mut self, v: u8) -> Result<()> {
        set_consistent(&mut self.hour_of_ampm, v, "HourOfAmPm")
    }
    fn set_clock_hour_of_ampm(&mut self, v: u8) -> Result<()> {
        set_consistent(&mut self.clock_hour_of_ampm, v, "ClockHourOfAmPm")
    }
    fn set_minute(&mut self, v: u8) -> Result<()> {
        set_consistent(&mut self.minute, v, "MinuteOfHour")
    }
    fn set_second(&mut self, v: u8) -> Result<()> {
        set_consistent(&mut self.second, v, "SecondOfMinute")
    }
    fn set_nanosecond(&mut self, v: u32) -> Result<()> {
        set_consistent(&mut self.nanosecond, v, "NanoOfSecond")
    }
    fn set_offset_secs(&mut self, v: i32) -> Result<()> {
        set_consistent(&mut self.offset_secs, v, "OffsetSeconds")
    }

    fn resolve(mut self) -> Result<WideParsedDateTime> {
        // 1. Resolve YearOfEra + Era -> ProlepticYear
        if let Some(yoe) = self.year_of_era {
            let resolved_year = if self.era_bc.unwrap_or(false) {
                1_i64
                    .checked_sub(yoe)
                    .ok_or_else(|| exec_datafusion_err!("BCE year overflow"))?
            } else {
                yoe
            };
            self.set_proleptic_year(resolved_year)?;
        } else if let (Some(is_bc), Some(py)) = (self.era_bc, self.proleptic_year)
            && ((is_bc && py > 0) || (!is_bc && py <= 0))
        {
            return Err(exec_datafusion_err!(
                "parsed Era conflicts with proleptic year {py}"
            ));
        }

        // 2. Resolve date fields (Year, Month/Day, Ordinal DayOfYear, or ISO Week)
        let (year, month, day) = if let (Some(iso_y), Some(iso_w)) = (self.iso_year, self.iso_week)
        {
            let dow = self.weekday_mon1.unwrap_or(1);
            let (y, m, d) = resolve_iso_week_date(iso_y, iso_w, dow)?;
            if let Some(py) = self.proleptic_year
                && py != y
            {
                return Err(exec_datafusion_err!(
                    "proleptic year {py} conflicts with ISO week date year {y}"
                ));
            }
            if let Some(em) = self.month
                && em != m
            {
                return Err(exec_datafusion_err!(
                    "month {em} conflicts with ISO week date month {m}"
                ));
            }
            if let Some(ed) = self.day
                && ed != d
            {
                return Err(exec_datafusion_err!(
                    "day {ed} conflicts with ISO week date day {d}"
                ));
            }
            (y, m, d)
        } else {
            let year = self.proleptic_year.unwrap_or(1970);
            if let Some(ordinal) = self.ordinal {
                let max_doy = if is_leap_year(year) { 366 } else { 365 };
                if ordinal < 1 || ordinal > max_doy {
                    return Err(exec_datafusion_err!(
                        "Invalid value for DayOfYear (valid values 1 - {max_doy}) in year {year}: {ordinal}"
                    ));
                }
                let jan1 = days_from_civil_i128(year, 1, 1)
                    .ok_or_else(|| exec_datafusion_err!("year {year} out of range"))?;
                let (ry, rm, rd) = civil_from_days_i128(jan1 + i128::from(ordinal - 1))
                    .ok_or_else(|| exec_datafusion_err!("resolved ordinal date out of range"))?;
                if let Some(em) = self.month
                    && em != rm
                {
                    return Err(exec_datafusion_err!(
                        "MonthOfYear {em} differs from DayOfYear-derived month {rm}"
                    ));
                }
                if let Some(ed) = self.day
                    && ed != rd
                {
                    return Err(exec_datafusion_err!(
                        "DayOfMonth {ed} differs from DayOfYear-derived day {rd}"
                    ));
                }
                (ry, rm, rd)
            } else {
                let month = match (self.month, self.quarter) {
                    (Some(m), Some(q)) => {
                        let actual_q = (m.saturating_sub(1)) / 3 + 1;
                        if actual_q != q {
                            return Err(exec_datafusion_err!(
                                "MonthOfYear {m} conflicts with QuarterOfYear {q}"
                            ));
                        }
                        m
                    }
                    (Some(m), None) => m,
                    (None, Some(q)) => (q - 1) * 3 + 1,
                    (None, None) => 1,
                };
                let day = self
                    .day
                    .unwrap_or_else(|| self.week_of_month.map(|w| (w - 1) * 7 + 1).unwrap_or(1));
                let Some(max_day) = days_in_month(year, month) else {
                    return Err(exec_datafusion_err!("invalid month: {month}"));
                };
                if day < 1 || day > max_day {
                    return Err(exec_datafusion_err!(
                        "Invalid date {year}-{month:02}-{day:02} (max day {max_day})"
                    ));
                }
                (year, month, day)
            }
        };

        // Cross-check Quarter, Weekday, WeekOfMonth, AlignedWeekOfMonth if present
        if let Some(q) = self.quarter {
            let actual_q = (month - 1) / 3 + 1;
            if actual_q != q {
                return Err(exec_datafusion_err!(
                    "QuarterOfYear {q} conflicts with resolved month {month}"
                ));
            }
        }
        if let Some(expected_dow) = self.weekday_mon1 {
            let days = days_from_civil_i128(year, month, day)
                .ok_or_else(|| exec_datafusion_err!("resolved date out of range"))?;
            let actual_dow = ((days.rem_euclid(7) + 3).rem_euclid(7) + 1) as u8;
            if expected_dow != actual_dow {
                return Err(exec_datafusion_err!(
                    "DayOfWeek {expected_dow} conflicts with resolved date {year}-{month:02}-{day:02}"
                ));
            }
        }
        if let Some(expected_wom) = self.week_of_month {
            let actual_wom = (day - 1) / 7 + 1;
            if expected_wom != actual_wom {
                return Err(exec_datafusion_err!(
                    "week-of-month {expected_wom} conflicts with resolved date {year}-{month:02}-{day:02}"
                ));
            }
        }
        if let Some(expected_awom) = self.aligned_week_of_month {
            let actual_awom = (day - 1) % 7 + 1;
            if expected_awom != actual_awom {
                return Err(exec_datafusion_err!(
                    "aligned week-of-month {expected_awom} conflicts with resolved date {year}-{month:02}-{day:02}"
                ));
            }
        }

        // 3. Resolve time-of-day fields (NanoOfDay / MilliOfDay / ClockHour / 12h + AM/PM defaults)
        if let Some(nanos) = self.nano_of_day {
            let secs = nanos / 1_000_000_000;
            let ns = (nanos % 1_000_000_000) as u32;
            if secs > 86_399 {
                return Err(exec_datafusion_err!("invalid nano-of-day: {nanos}"));
            }
            self.set_hour_24((secs / 3_600) as u8)?;
            self.set_minute(((secs % 3_600) / 60) as u8)?;
            self.set_second((secs % 60) as u8)?;
            self.set_nanosecond(ns)?;
        }
        if let Some(millis) = self.milli_of_day {
            let secs = millis / 1_000;
            let ns = (millis % 1_000) * 1_000_000;
            if secs > 86_399 {
                return Err(exec_datafusion_err!("invalid milli-of-day: {millis}"));
            }
            self.set_hour_24((secs / 3_600) as u8)?;
            self.set_minute(((secs % 3_600) / 60) as u8)?;
            self.set_second((secs % 60) as u8)?;
            self.set_nanosecond(ns)?;
        }

        if let Some(ch24) = self.clock_hour_24 {
            let mapped = if ch24 == 24 { 0 } else { ch24 };
            self.set_hour_24(mapped)?;
        }
        if let Some(ch12) = self.clock_hour_of_ampm {
            let mapped = ch12 % 12;
            self.set_hour_of_ampm(mapped)?;
        }

        let hour = match (self.hour_24, self.hour_of_ampm, self.ampm_is_pm) {
            (Some(h24), maybe_h12, maybe_pm) => {
                if let Some(h12) = maybe_h12
                    && h24 % 12 != h12
                {
                    return Err(exec_datafusion_err!(
                        "HourOfDay {h24} conflicts with 12-hour value {h12}"
                    ));
                }
                if let Some(is_pm) = maybe_pm
                    && (h24 >= 12) != is_pm
                {
                    return Err(exec_datafusion_err!(
                        "HourOfDay {h24} conflicts with AM/PM marker"
                    ));
                }
                h24
            }
            // Bare 'h'/'K' without 'a' defaults to AM (`DateTimeFormatterHelper.toLocalTime`).
            (None, Some(h12), maybe_pm) => h12 + if maybe_pm.unwrap_or(false) { 12 } else { 0 },
            // Bare 'a' without hour defaults to 12:00 for PM and 00:00 for AM.
            (None, None, Some(is_pm)) => {
                if is_pm {
                    12
                } else {
                    0
                }
            }
            (None, None, None) => 0,
        };
        let minute = self.minute.unwrap_or(0);
        let second = self.second.unwrap_or(0);
        let nanosecond = self.nanosecond.unwrap_or(0);

        Ok(WideParsedDateTime {
            datetime: WideCivilDateTime {
                year,
                month,
                day,
                hour,
                minute,
                second,
                nanosecond,
            },
            offset_secs: self.offset_secs,
            timezone: self.timezone,
            raw_timezone: self.raw_timezone,
            preferred_offset_secs: self.preferred_offset_secs,
        })
    }
}

fn parse_field_spec(
    spec: &DateTimeFieldSpec,
    value: &str,
    position: usize,
    locale: &LocaleData,
    reserve_trailing_digits: usize,
    state: &mut WideParseState,
) -> Result<usize> {
    match spec.kind {
        DateTimeField::Era => parse_era(value, position, spec.style, locale, state),
        DateTimeField::YearOfEra => {
            let (next, year) = parse_year_number(
                value,
                position,
                spec.width,
                spec.sign_style,
                true,
                reserve_trailing_digits,
            )?;
            state.set_year_of_era(year)?;
            Ok(next)
        }
        DateTimeField::ProlepticYear => {
            let (next, year) = parse_year_number(
                value,
                position,
                spec.width,
                spec.sign_style,
                false,
                reserve_trailing_digits,
            )?;
            state.set_proleptic_year(year)?;
            Ok(next)
        }
        DateTimeField::WeekBasedYear => {
            let (next, year) = parse_year_number(
                value,
                position,
                spec.width,
                spec.sign_style,
                false,
                reserve_trailing_digits,
            )?;
            state.set_iso_year(year)?;
            Ok(next)
        }
        DateTimeField::QuarterOfYear => parse_quarter(value, position, spec.width, locale, state),
        DateTimeField::MonthOfYear => parse_month(
            value,
            position,
            spec.width,
            locale,
            reserve_trailing_digits,
            state,
        ),
        DateTimeField::DayOfMonth => {
            let (next, day) = parse_number(
                value,
                position,
                number_bounds(spec.width, 2),
                reserve_trailing_digits,
            )?;
            if !(1..=31).contains(&day) {
                return Err(exec_datafusion_err!(
                    "Invalid value for DayOfMonth (valid values 1 - 31): {day}"
                ));
            }
            state.set_day(day as u8)?;
            Ok(next)
        }
        DateTimeField::DayOfYear => {
            let (next, ordinal) =
                parse_number(value, position, (spec.width, 3), reserve_trailing_digits)?;
            if !(1..=366).contains(&ordinal) {
                return Err(exec_datafusion_err!(
                    "Invalid value for DayOfYear (valid values 1 - 366): {ordinal}"
                ));
            }
            state.set_ordinal(ordinal as u16)?;
            Ok(next)
        }
        DateTimeField::DayOfWeek => match spec.style {
            FieldStyle::Numeric | FieldStyle::LocalizedNumeric => {
                let (next, weekday) = parse_number(
                    value,
                    position,
                    number_bounds(spec.width, 1),
                    reserve_trailing_digits,
                )?;
                if !(1..=7).contains(&weekday) {
                    return Err(exec_datafusion_err!("invalid ISO weekday: {weekday}"));
                }
                state.set_weekday_mon1(weekday as u8)?;
                Ok(next)
            }
            _ => parse_weekday_text(value, position, spec.width, locale, state),
        },
        DateTimeField::WeekOfWeekBasedYear => {
            let (next, week) = parse_number(
                value,
                position,
                number_bounds(spec.width, 2),
                reserve_trailing_digits,
            )?;
            if !(1..=53).contains(&week) {
                return Err(exec_datafusion_err!("invalid ISO week: {week}"));
            }
            state.set_iso_week(week as u8)?;
            Ok(next)
        }
        DateTimeField::WeekOfMonth => {
            parse_week_of_month_field(value, position, spec.width, reserve_trailing_digits, state)
        }
        DateTimeField::AlignedWeekOfMonth => parse_aligned_week_of_month_field(
            value,
            position,
            spec.width,
            reserve_trailing_digits,
            state,
        ),
        DateTimeField::AmPmOfDay => parse_am_pm(value, position, locale, state),
        DateTimeField::HourOfDay => {
            let (next, hour) = parse_number(
                value,
                position,
                number_bounds(spec.width, 2),
                reserve_trailing_digits,
            )?;
            if hour >= 24 {
                return Err(exec_datafusion_err!(
                    "Invalid value for HourOfDay (valid values 0 - 23): {hour}"
                ));
            }
            state.set_hour_24(hour as u8)?;
            Ok(next)
        }
        DateTimeField::ClockHourOfDay => {
            let (next, hour) = parse_number(
                value,
                position,
                number_bounds(spec.width, 2),
                reserve_trailing_digits,
            )?;
            if !(1..=24).contains(&hour) {
                return Err(exec_datafusion_err!(
                    "Invalid value for ClockHourOfDay (valid values 1 - 24): {hour}"
                ));
            }
            state.set_clock_hour_24(hour as u8)?;
            Ok(next)
        }
        DateTimeField::HourOfAmPm => {
            let (next, hour) = parse_number(
                value,
                position,
                number_bounds(spec.width, 2),
                reserve_trailing_digits,
            )?;
            if hour >= 12 {
                return Err(exec_datafusion_err!(
                    "Invalid value for HourOfAmPm (valid values 0 - 11): {hour}"
                ));
            }
            state.set_hour_of_ampm(hour as u8)?;
            Ok(next)
        }
        DateTimeField::ClockHourOfAmPm => {
            let (next, hour) = parse_number(
                value,
                position,
                number_bounds(spec.width, 2),
                reserve_trailing_digits,
            )?;
            if !(1..=12).contains(&hour) {
                return Err(exec_datafusion_err!(
                    "Invalid value for ClockHourOfAmPm (valid values 1 - 12): {hour}"
                ));
            }
            state.set_clock_hour_of_ampm(hour as u8)?;
            Ok(next)
        }
        DateTimeField::MinuteOfHour => {
            let (next, minute) = parse_number(
                value,
                position,
                number_bounds(spec.width, 2),
                reserve_trailing_digits,
            )?;
            if minute >= 60 {
                return Err(exec_datafusion_err!(
                    "Invalid value for MinuteOfHour (valid values 0 - 59): {minute}"
                ));
            }
            state.set_minute(minute as u8)?;
            Ok(next)
        }
        DateTimeField::SecondOfMinute => {
            let (next, second) = parse_number(
                value,
                position,
                number_bounds(spec.width, 2),
                reserve_trailing_digits,
            )?;
            if second >= 60 {
                return Err(exec_datafusion_err!(
                    "Invalid value for SecondOfMinute (valid values 0 - 59): {second}"
                ));
            }
            state.set_second(second as u8)?;
            Ok(next)
        }
        DateTimeField::MilliOfDay => {
            let (next, millis) = parse_number(value, position, (1, 8), reserve_trailing_digits)?;
            let millis_u32 = u32::try_from(millis)
                .map_err(|_| exec_datafusion_err!("MilliOfDay overflow: {millis}"))?;
            state.milli_of_day = Some(millis_u32);
            Ok(next)
        }
        DateTimeField::NanoOfSecond => {
            let (next, nanos) = parse_number(
                value,
                position,
                number_bounds(spec.width, 9),
                reserve_trailing_digits,
            )?;
            if nanos >= 1_000_000_000 {
                return Err(exec_datafusion_err!("NanoOfSecond out of range: {nanos}"));
            }
            state.set_nanosecond(nanos as u32)?;
            Ok(next)
        }
        DateTimeField::NanoOfDay => {
            let (next, nanos) = parse_number(value, position, (1, 14), reserve_trailing_digits)?;
            state.nano_of_day = Some(nanos);
            Ok(next)
        }
    }
}

fn parse_fraction_spec(
    spec: &FractionSpec,
    value: &str,
    position: usize,
    state: &mut WideParseState,
) -> Result<usize> {
    match spec.field {
        FractionField::NanoOfSecond => {
            let (next, nanos) = parse_fraction(value, position, spec.min_width, spec.max_width)?;
            state.set_nanosecond(nanos)?;
            Ok(next)
        }
        FractionField::NanoOfDay => {
            let (next, nanos) = parse_number(value, position, (1, 14), 0)?;
            state.nano_of_day = Some(nanos);
            Ok(next)
        }
        FractionField::MilliOfDay => {
            let (next, millis) = parse_number(value, position, (1, 8), 0)?;
            let millis_u32 = u32::try_from(millis)
                .map_err(|_| exec_datafusion_err!("MilliOfDay overflow: {millis}"))?;
            state.milli_of_day = Some(millis_u32);
            Ok(next)
        }
    }
}

fn parse_zone_spec(
    spec: &ZoneSpec,
    value: &str,
    position: usize,
    state: &mut WideParseState,
) -> Result<usize> {
    match spec.kind {
        ZoneField::IsoOffset => {
            let (next, secs) = parse_offset(value, position, spec.width, spec.zero_as_z)?;
            state.set_offset_secs(secs)?;
            Ok(next)
        }
        ZoneField::Rfc822Offset => {
            let (next, secs) = parse_rfc822_offset(value, position)?;
            state.set_offset_secs(secs)?;
            Ok(next)
        }
        ZoneField::LocalizedOffset => {
            let (next, secs) = parse_localized_offset(value, position)?;
            state.set_offset_secs(secs)?;
            Ok(next)
        }
        ZoneField::ZoneId => parse_zone_id_or_name(value, position, false, state),
        ZoneField::ZoneName => parse_zone_id_or_name(value, position, true, state),
    }
}
