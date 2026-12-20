// SPDX-License-Identifier: Apache-2.0

use std::fmt::Display;
use std::ops::RangeInclusive;

use arrow::datatypes::TimeUnit;
use datafusion_common::{Result, exec_datafusion_err, internal_err};
use sail_common::datetime::calendar::{
    MICROS_PER_SECOND, NANOS_PER_MICRO, WideCivilDateTime, civil_from_days_i128,
    civil_to_micros_i128, days_from_civil_i128, days_in_month, is_leap_year,
};
use sail_common::datetime::timezone::{MAX_ZONE_OFFSET_SECS, SparkTimeZone};

use super::locale::LocaleData;
use super::pattern::{
    DateTimeField, DateTimeFieldSpec, DateTimeFormat, DateTimeItem, FieldStyle, FractionField,
    FractionSpec, SignStyle, ZoneField, ZoneSpec, ZoneStyle,
};
use super::zone_names::{parse_full_zone_name, parse_region_zone_id, parse_short_zone_name};

/// Wide proleptic Gregorian parse result supporting `±5.88M` years, nanosecond fractions,
/// explicit UTC offsets, and pre-parsed [`SparkTimeZone`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WideParsedDateTime {
    pub datetime: WideCivilDateTime,
    pub offset_secs: Option<i32>,
    pub timezone: Option<SparkTimeZone>,
}

impl WideParsedDateTime {
    /// Converts the parsed calendar date to Arrow `Date32` epoch days (`±5.88M` years).
    #[inline]
    pub fn to_date32(self) -> Result<i32> {
        let dt = self.datetime;
        dt.to_date32().ok_or_else(|| {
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
    pub fn to_time_nanos(self) -> i64 {
        self.datetime.to_time_nanos().unwrap_or(0)
    }

    /// Localizes the parsed date-time to UTC epoch microseconds (`Timestamp(Microsecond, Some("UTC"))`),
    /// honoring any parsed numeric offset or zone before falling back to `default_zone`.
    #[inline]
    pub fn to_utc_micros(self, default_zone: &SparkTimeZone) -> Result<i64> {
        self.to_utc_ticks(TimeUnit::Microsecond, default_zone)
    }

    /// Localizes the parsed date-time to UTC epoch ticks in `unit`, preserving sub-microsecond
    /// nanoseconds for `TimeUnit::Nanosecond` and wide `i128` spans for `Second`/`Millisecond`.
    /// Matches Spark `TimestampFormatter.extractMicros` (`ZonedDateTime.of(ld, lt, zoneId)`),
    /// always resolving DST fall-back overlaps to the earlier offset.
    pub fn to_utc_ticks(self, unit: TimeUnit, default_zone: &SparkTimeZone) -> Result<i64> {
        let dt = self.datetime;
        let local_micros = civil_to_micros_i128(
            dt.year,
            dt.month,
            dt.day,
            dt.hour,
            dt.minute,
            dt.second,
            dt.nanosecond / 1_000,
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
            let wide_utc = zone
                .local_to_utc_micros_wide_i128(local_micros, None, false)
                .ok_or_else(|| {
                    exec_datafusion_err!("[DATETIME_OVERFLOW] parsed timestamp out of range")
                })?;
            if matches!(unit, TimeUnit::Microsecond | TimeUnit::Nanosecond)
                && i64::try_from(wide_utc).is_err()
            {
                return Err(exec_datafusion_err!(
                    "[DATETIME_OVERFLOW] parsed timestamp overflows i64 microseconds"
                ));
            }
            wide_utc
        };

        let ticks_i128 = match unit {
            TimeUnit::Second => utc_micros_i128.div_euclid(i128::from(MICROS_PER_SECOND)),
            TimeUnit::Millisecond => utc_micros_i128.div_euclid(1_000),
            TimeUnit::Microsecond => utc_micros_i128,
            TimeUnit::Nanosecond => utc_micros_i128
                .checked_mul(i128::from(NANOS_PER_MICRO))
                .and_then(|ns| ns.checked_add(i128::from(dt.nanosecond % 1_000)))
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
    pub fn to_ntz_ticks(self, unit: TimeUnit, allow_timezone: bool) -> Result<i64> {
        if !allow_timezone && (self.offset_secs.is_some() || self.timezone.is_some()) {
            return Err(exec_datafusion_err!(
                "[CANNOT_PARSE_TIMESTAMP] Cannot parse TIMESTAMP_NTZ with explicit timezone or offset"
            ));
        }
        self.datetime.to_ntz_ticks(unit).ok_or_else(|| {
            exec_datafusion_err!("[DATETIME_OVERFLOW] parsed TIMESTAMP_NTZ overflows i64 ticks")
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
struct WideParseState {
    era_bc: Option<bool>,
    proleptic_year: Option<i64>,
    year_of_era: Option<i64>,
    month: Option<u8>,
    day: Option<u8>,
    ordinal: Option<u16>,
    ampm_is_pm: Option<bool>,
    hour_24: Option<u8>,
    clock_hour_24: Option<u8>,
    hour_of_ampm: Option<u8>,
    clock_hour_of_ampm: Option<u8>,
    minute: Option<u8>,
    second: Option<u8>,
    nanosecond: Option<u32>,
    offset_secs: Option<i32>,
    timezone: Option<SparkTimeZone>,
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
}

/// Computes the exact digit count required by immediately following adjacent fixed-width numeric
/// items so variable-width fields (`'y'`, `'yyy'`, `'D'`, `'M'`, `'d'`, `'H'`, `'m'`, `'s'`) do
/// not consume digits needed by trailing fixed-width fields in patterns such as `'yMMdd'`.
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
        DateTimeField::YearOfEra | DateTimeField::ProlepticYear => {
            (spec.width == 2 || spec.width >= 4).then_some(spec.width)
        }
        DateTimeField::DayOfYear => (spec.width == 3).then_some(3),
        _ => (spec.width >= 2).then_some(spec.width),
    }
}

fn field_has_variable_width_in_numeric_run(spec: &DateTimeFieldSpec) -> bool {
    match spec.kind {
        DateTimeField::YearOfEra | DateTimeField::ProlepticYear => spec.width != 2,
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
                let snapshot = *state;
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
pub(super) fn consume_ignore_case(value: &str, position: usize, expected: &str) -> Option<usize> {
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

#[inline]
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
    let Some(tail) = value.as_bytes().get(position..) else {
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

/// Parses a year field according to OpenJDK 17 `DateTimeFormatter` (`ResolverStyle.STRICT`):
/// - `'yy'` (`SignStyle::Never`): unsigned `2` digits -> `2000 + yy` (rejects `'+'`/`'-'`).
/// - `'yyyy'..'yyyyyy'` (`SignStyle::ExceedsPad`): `'+'` requires `(width + 1)..=7` digits;
///   `'-'` (proleptic only) requires `width..=7` digits (rejecting `-0`); unsigned requires `width`.
/// - `'y'` / `'yyy'` (`SignStyle::Normal` / `NotNegative`): rejects `'+'`; `'-'` (proleptic only)
///   and unsigned both accept `width..=7` digits (`'yyy'` accepts 3- and 4-digit years like `2024`).
fn parse_year_number(
    value: &str,
    position: usize,
    width: usize,
    sign_style: SignStyle,
    is_year_of_era: bool,
    reserve_trailing_digits: usize,
) -> Result<(usize, i64)> {
    let first_byte = value.as_bytes().get(position).copied();
    let max_d = 7.max(width);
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
        SignStyle::ExceedsPad | SignStyle::Normal | SignStyle::NotNegative => match first_byte {
            Some(b'+') if sign_style == SignStyle::ExceedsPad => {
                let min_d = width + 1;
                let (next, raw) = parse_number(
                    value,
                    position + 1,
                    (min_d, 7.max(min_d)),
                    reserve_trailing_digits,
                )?;
                if raw == 0 {
                    return Err(exec_datafusion_err!("+0 year is invalid in strict mode"));
                }
                Ok((
                    next,
                    i64::try_from(raw).map_err(|_| exec_datafusion_err!("year overflow"))?,
                ))
            }
            Some(b'+') => Err(exec_datafusion_err!(
                "unexpected '+' sign for year at byte offset {position}"
            )),
            Some(b'-') if sign_style != SignStyle::NotNegative && !is_year_of_era => {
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
                let bounds = if sign_style == SignStyle::ExceedsPad {
                    (width, width)
                } else {
                    (width, max_d)
                };
                let (next, raw) = parse_number(value, position, bounds, reserve_trailing_digits)?;
                Ok((
                    next,
                    i64::try_from(raw).map_err(|_| exec_datafusion_err!("year overflow"))?,
                ))
            }
        },
    }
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
    [(bc, true), (ad, false)]
        .iter()
        .filter_map(|(text, is_bc)| {
            consume_ignore_case(value, position, text).map(|next| (next, *is_bc))
        })
        .max_by_key(|(next, _)| *next)
        .ok_or_else(|| exec_datafusion_err!("expected era text at byte offset {position}"))
        .and_then(|(next, is_bc)| {
            set_consistent(&mut state.era_bc, is_bc, "Era")?;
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
        return parse_bounded_u8(
            value,
            position,
            count,
            reserve_trailing_digits,
            1..=12,
            "MonthOfYear",
            &mut state.month,
        );
    }
    let choices: &[&str] = if count == 3 {
        &locale.months_short
    } else {
        &locale.months_full
    };
    let (next, index) = parse_text(value, position, choices)?;
    set_consistent(&mut state.month, (index + 1) as u8, "MonthOfYear")?;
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
        set_consistent(&mut state.ampm_is_pm, false, "AmPmOfDay")?;
        Ok(next)
    } else if let Some(next) = consume_ignore_case(value, position, pm) {
        set_consistent(&mut state.ampm_is_pm, true, "AmPmOfDay")?;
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
                (next, seconds) = parse_number(value, next + 1, (2, 2), 0)?;
            }
        }
        _ => return internal_err!("invalid ISO offset pattern width: {count}"),
    }

    offset_secs_from_components(sign, hours, minutes, seconds).map(|secs| (next, secs))
}

fn parse_localized_offset(value: &str, position: usize, style: ZoneStyle) -> Result<(usize, i32)> {
    let Some(next) = consume_ignore_case(value, position, "GMT") else {
        return Err(exec_datafusion_err!(
            "expected localized offset at byte offset {position}"
        ));
    };
    if !matches!(value.as_bytes().get(next), Some(b'+' | b'-')) {
        return Ok((next, 0));
    }
    let sign = parse_offset_sign(value, next)?;
    if style == ZoneStyle::Full {
        // Full localized offset ('OOOO' / 'ZZZZ'): strictly `GMT±HH:MM[:SS]`.
        let (pos_h, hours) = parse_number(value, next + 1, (2, 2), 0)?;
        let pos_colon = consume_literal(value, pos_h, ":")?;
        let (mut pos, minutes) = parse_number(value, pos_colon, (2, 2), 0)?;
        let mut seconds = 0u64;
        if value.as_bytes().get(pos) == Some(&b':') {
            (pos, seconds) = parse_number(value, pos + 1, (2, 2), 0)?;
        }
        return offset_secs_from_components(sign, hours, minutes, seconds).map(|secs| (pos, secs));
    }

    // Short localized offset ('O'): `GMT±H[:MM[:SS]]` or `GMT±HH[:MM[:SS]]`.
    let (mut pos, hours) = parse_number(value, next + 1, (1, 2), 0)?;
    let mut minutes = 0u64;
    let mut seconds = 0u64;
    if value.as_bytes().get(pos) == Some(&b':') {
        (pos, minutes) = parse_number(value, pos + 1, (2, 2), 0)?;
        if value.as_bytes().get(pos) == Some(&b':') {
            (pos, seconds) = parse_number(value, pos + 1, (2, 2), 0)?;
        }
    }
    offset_secs_from_components(sign, hours, minutes, seconds).map(|secs| (pos, secs))
}

fn parse_rfc822_offset(value: &str, position: usize) -> Result<(usize, i32)> {
    // OpenJDK `OffsetIdPrinterParser("+HHMM", "+0000")` ('Z', 'ZZ', 'ZZZ'): strictly `±HHMM`.
    let sign = parse_offset_sign(value, position)?;
    let (next_h, hours) = parse_number(value, position + 1, (2, 2), 0)?;
    let (next, minutes) = parse_number(value, next_h, (2, 2), 0)?;
    offset_secs_from_components(sign, hours, minutes, 0).map(|secs| (next, secs))
}

/// Parses a strict colon-separated offset `±HH:MM[:SS]` accepted by OpenJDK 17 `'VV'`/`'z'`/`'zzzz'`.
fn parse_colon_offset(value: &str, position: usize) -> Option<(usize, i32)> {
    let sign = parse_offset_sign(value, position).ok()?;
    let (pos_h, hours) = parse_number(value, position + 1, (2, 2), 0).ok()?;
    if value.as_bytes().get(pos_h) != Some(&b':') {
        return None;
    }
    let (mut pos, minutes) = parse_number(value, pos_h + 1, (2, 2), 0).ok()?;
    let mut seconds = 0u64;
    if value.as_bytes().get(pos) == Some(&b':') {
        (pos, seconds) = parse_number(value, pos + 1, (2, 2), 0).ok()?;
    }
    let secs = offset_secs_from_components(sign, hours, minutes, seconds).ok()?;
    Some((pos, secs))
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
    let total = hours
        .checked_mul(3_600)
        .and_then(|h| h.checked_add(minutes * 60 + seconds))
        .and_then(|t| i32::try_from(t).ok())
        .filter(|&t| t <= MAX_ZONE_OFFSET_SECS)
        .ok_or_else(|| {
            exec_datafusion_err!("datetime offset exceeds the valid range of -18:00 to +18:00")
        })?;
    Ok(sign * total)
}

/// Parses OpenJDK 17 timezone tokens with strict style separation and case-insensitive matching:
/// - `'VV'` (`ZoneStyle::Id`): `Z`, `±HH:MM[:SS]`, `(UTC|GMT|UT)[±HH:MM[:SS]]`, and IANA/`SystemV/*`
///   region IDs (strictly rejecting Java `SHORT_IDS` such as `PST`, `EST`, `IST`).
/// - `'z'` (`ZoneStyle::Short`): offsets, short CLDR abbreviations (`PST`, `PDT`, `NST`, ...), and
///   region IDs (rejecting full display names such as `"Pacific Standard Time"`).
/// - `'zzzz'` (`ZoneStyle::Full`): offsets, full CLDR display names (`"Pacific Standard Time"`,
///   `"Philippine Standard Time"`, ...), and region IDs (rejecting short-only abbreviations).
fn parse_zone_id_or_name(
    value: &str,
    position: usize,
    style: ZoneStyle,
    state: &mut WideParseState,
) -> Result<usize> {
    if style == ZoneStyle::Full
        && let Some((next, tz)) = parse_full_zone_name(value, position)
    {
        state.timezone = Some(tz);
        return Ok(next);
    }

    // Pure signed colon offset (`+08:00`, `-05:30:45`).
    if let Some((next, secs)) = parse_colon_offset(value, position) {
        set_consistent(&mut state.offset_secs, secs, "OffsetSeconds")?;
        state.timezone = Some(SparkTimeZone::FixedOffset(secs));
        return Ok(next);
    }

    // Prefixed colon offset (`UTC+08:00`, `GMT+05:30:45`, `UT-04:00`), case-insensitive.
    for prefix in ["UTC", "GMT", "UT"] {
        if let Some(after_prefix) = consume_ignore_case(value, position, prefix)
            && let Some((next, secs)) = parse_colon_offset(value, after_prefix)
        {
            set_consistent(&mut state.offset_secs, secs, "OffsetSeconds")?;
            state.timezone = Some(SparkTimeZone::FixedOffset(secs));
            return Ok(next);
        }
    }

    let Some(tail) = value.get(position..) else {
        return Err(exec_datafusion_err!(
            "expected timezone at byte offset {position}"
        ));
    };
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

    let tz = match style {
        ZoneStyle::Short => {
            parse_short_zone_name(token).or_else(|| parse_region_zone_id(token, false))
        }
        ZoneStyle::Full => parse_region_zone_id(token, false),
        ZoneStyle::Id => parse_region_zone_id(token, true),
    }
    .ok_or_else(|| {
        exec_datafusion_err!(
            "[INVALID_TIMEZONE] Unrecognized timezone '{token}' at byte offset {position}"
        )
    })?;
    state.timezone = Some(tz);
    Ok(next)
}

fn set_consistent<T: Copy + PartialEq + Display>(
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

fn parse_bounded_u8(
    value: &str,
    position: usize,
    width: usize,
    reserve_trailing_digits: usize,
    range: RangeInclusive<u64>,
    field_name: &str,
    slot: &mut Option<u8>,
) -> Result<usize> {
    let (next, raw) = parse_number(
        value,
        position,
        number_bounds(width, 2),
        reserve_trailing_digits,
    )?;
    if !range.contains(&raw) {
        return Err(exec_datafusion_err!(
            "Invalid value for {field_name} (valid values {} - {}): {raw}",
            range.start(),
            range.end()
        ));
    }
    set_consistent(slot, raw as u8, field_name)?;
    Ok(next)
}

impl WideParseState {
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
            set_consistent(&mut self.proleptic_year, resolved_year, "Year")?;
        } else if let (Some(is_bc), Some(py)) = (self.era_bc, self.proleptic_year)
            && ((is_bc && py > 0) || (!is_bc && py <= 0))
        {
            return Err(exec_datafusion_err!(
                "parsed Era conflicts with proleptic year {py}"
            ));
        }

        // 2. Resolve date fields (Year, Month/Day, or Ordinal DayOfYear)
        let year = self.proleptic_year.unwrap_or(1970);
        let (year, month, day) = if let Some(ordinal) = self.ordinal {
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
            let month = self.month.unwrap_or(1);
            let day = self.day.unwrap_or(1);
            let Some(max_day) = days_in_month(year, month) else {
                return Err(exec_datafusion_err!("invalid month: {month}"));
            };
            if day < 1 || day > max_day {
                return Err(exec_datafusion_err!(
                    "Invalid date {year}-{month:02}-{day:02} (max day {max_day})"
                ));
            }
            (year, month, day)
        };

        // 3. Resolve time-of-day fields (ClockHour / 12h + AM/PM defaults)
        if let Some(ch24) = self.clock_hour_24 {
            let mapped = if ch24 == 24 { 0 } else { ch24 };
            set_consistent(&mut self.hour_24, mapped, "HourOfDay")?;
        }
        if let Some(ch12) = self.clock_hour_of_ampm {
            set_consistent(&mut self.hour_of_ampm, ch12 % 12, "HourOfAmPm")?;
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

        Ok(WideParsedDateTime {
            datetime: WideCivilDateTime {
                year,
                month,
                day,
                hour,
                minute: self.minute.unwrap_or(0),
                second: self.second.unwrap_or(0),
                nanosecond: self.nanosecond.unwrap_or(0),
            },
            offset_secs: self.offset_secs,
            timezone: self.timezone,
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
            if year < 1 {
                return Err(exec_datafusion_err!(
                    "Invalid value for YearOfEra (must be >= 1): {year}"
                ));
            }
            set_consistent(&mut state.year_of_era, year, "YearOfEra")?;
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
            set_consistent(&mut state.proleptic_year, year, "Year")?;
            Ok(next)
        }
        DateTimeField::MonthOfYear => parse_month(
            value,
            position,
            spec.width,
            locale,
            reserve_trailing_digits,
            state,
        ),
        DateTimeField::DayOfMonth => parse_bounded_u8(
            value,
            position,
            spec.width,
            reserve_trailing_digits,
            1..=31,
            "DayOfMonth",
            &mut state.day,
        ),
        DateTimeField::DayOfYear => {
            let (next, ordinal) =
                parse_number(value, position, (spec.width, 3), reserve_trailing_digits)?;
            if !(1..=366).contains(&ordinal) {
                return Err(exec_datafusion_err!(
                    "Invalid value for DayOfYear (valid values 1 - 366): {ordinal}"
                ));
            }
            set_consistent(&mut state.ordinal, ordinal as u16, "DayOfYear")?;
            Ok(next)
        }
        DateTimeField::AmPmOfDay => parse_am_pm(value, position, locale, state),
        DateTimeField::HourOfDay => parse_bounded_u8(
            value,
            position,
            spec.width,
            reserve_trailing_digits,
            0..=23,
            "HourOfDay",
            &mut state.hour_24,
        ),
        DateTimeField::ClockHourOfDay => parse_bounded_u8(
            value,
            position,
            spec.width,
            reserve_trailing_digits,
            1..=24,
            "ClockHourOfDay",
            &mut state.clock_hour_24,
        ),
        DateTimeField::HourOfAmPm => parse_bounded_u8(
            value,
            position,
            spec.width,
            reserve_trailing_digits,
            0..=11,
            "HourOfAmPm",
            &mut state.hour_of_ampm,
        ),
        DateTimeField::ClockHourOfAmPm => parse_bounded_u8(
            value,
            position,
            spec.width,
            reserve_trailing_digits,
            1..=12,
            "ClockHourOfAmPm",
            &mut state.clock_hour_of_ampm,
        ),
        DateTimeField::MinuteOfHour => parse_bounded_u8(
            value,
            position,
            spec.width,
            reserve_trailing_digits,
            0..=59,
            "MinuteOfHour",
            &mut state.minute,
        ),
        DateTimeField::SecondOfMinute => parse_bounded_u8(
            value,
            position,
            spec.width,
            reserve_trailing_digits,
            0..=59,
            "SecondOfMinute",
            &mut state.second,
        ),
        other => internal_err!("unsupported datetime parse field: {other:?}"),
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
            set_consistent(&mut state.nanosecond, nanos, "NanoOfSecond")?;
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
            set_consistent(&mut state.offset_secs, secs, "OffsetSeconds")?;
            Ok(next)
        }
        ZoneField::Rfc822Offset => {
            let (next, secs) = parse_rfc822_offset(value, position)?;
            set_consistent(&mut state.offset_secs, secs, "OffsetSeconds")?;
            Ok(next)
        }
        ZoneField::LocalizedOffset => {
            let (next, secs) = parse_localized_offset(value, position, spec.style)?;
            set_consistent(&mut state.offset_secs, secs, "OffsetSeconds")?;
            Ok(next)
        }
        ZoneField::ZoneId => parse_zone_id_or_name(value, position, ZoneStyle::Id, state),
        ZoneField::ZoneName => parse_zone_id_or_name(value, position, spec.style, state),
    }
}
