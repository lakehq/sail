// SPDX-License-Identifier: Apache-2.0

use datafusion_common::{Result, exec_err};

use super::parser::parse_datetime_pattern;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DateTimeFormat {
    pub(crate) items: Vec<DateTimeItem>,
    pub(crate) locale: LocaleSpec,
    pub(crate) resolver_style: ResolverStyle,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub enum LocaleSpec {
    #[default]
    Default,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum ResolverStyle {
    Strict,
    #[default]
    Smart,
    Lenient,
}

impl DateTimeFormat {
    pub fn for_parsing(pattern: &str) -> Result<Self> {
        parse_datetime_pattern(pattern, PatternUse::Parsing)
    }

    pub fn for_formatting(pattern: &str) -> Result<Self> {
        parse_datetime_pattern(pattern, PatternUse::Formatting)
    }

    pub fn for_time_parsing(pattern: &str) -> Result<Self> {
        let fmt = Self::for_parsing(pattern)?;
        fmt.validate_time_only(pattern)?;
        Ok(fmt)
    }

    pub fn for_time_formatting(pattern: &str) -> Result<Self> {
        let fmt = Self::for_formatting(pattern)?;
        fmt.validate_time_only(pattern)?;
        Ok(fmt)
    }

    /// Validates that `self` contains only time-of-day fields and literals (rejecting date and
    /// timezone fields on `TIME` values per Spark's `TimeFormatter` / `DateFormatClass`).
    pub fn validate_time_only(&self, pattern: &str) -> Result<()> {
        validate_items_time_only(&self.items, pattern)
    }

    /// Returns whether `self` contains any timezone or offset token.
    pub fn has_zone_fields(&self) -> bool {
        items_have_zone(&self.items)
    }
}

fn validate_items_time_only(items: &[DateTimeItem], pattern: &str) -> Result<()> {
    for item in items {
        match item {
            DateTimeItem::Literal(_) | DateTimeItem::Fraction(_) => {}
            DateTimeItem::Field(spec) if spec.kind.is_time_field() => {}
            DateTimeItem::Field(_) | DateTimeItem::Zone(_) => {
                return exec_err!(
                    "[INVALID_PARAMETER_VALUE.PATTERN] Unrecognized datetime pattern for TIME: '{pattern}'"
                );
            }
            DateTimeItem::Optional(inner) => validate_items_time_only(inner, pattern)?,
        }
    }
    Ok(())
}

fn items_have_zone(items: &[DateTimeItem]) -> bool {
    items.iter().any(|item| match item {
        DateTimeItem::Zone(_) => true,
        DateTimeItem::Optional(inner) => items_have_zone(inner),
        _ => false,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PatternUse {
    Parsing,
    Formatting,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum DateTimeItem {
    Literal(String),
    Field(DateTimeFieldSpec),
    Fraction(FractionSpec),
    Zone(ZoneSpec),
    Optional(Vec<DateTimeItem>),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct DateTimeFieldSpec {
    pub(crate) kind: DateTimeField,
    pub(crate) width: usize,
    pub(crate) style: FieldStyle,
    pub(crate) sign_style: SignStyle,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum DateTimeField {
    Era,
    ProlepticYear,
    YearOfEra,
    WeekBasedYear,
    QuarterOfYear,
    MonthOfYear,
    DayOfMonth,
    DayOfYear,
    DayOfWeek,
    WeekOfWeekBasedYear,
    WeekOfMonth,
    AlignedWeekOfMonth,
    AmPmOfDay,
    ClockHourOfAmPm,
    HourOfAmPm,
    ClockHourOfDay,
    HourOfDay,
    MinuteOfHour,
    SecondOfMinute,
    MilliOfDay,
    NanoOfSecond,
    NanoOfDay,
}

impl DateTimeField {
    #[inline]
    pub(crate) const fn is_time_field(self) -> bool {
        matches!(
            self,
            Self::AmPmOfDay
                | Self::ClockHourOfAmPm
                | Self::HourOfAmPm
                | Self::ClockHourOfDay
                | Self::HourOfDay
                | Self::MinuteOfHour
                | Self::SecondOfMinute
                | Self::MilliOfDay
                | Self::NanoOfSecond
                | Self::NanoOfDay
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum FieldStyle {
    Numeric,
    TextShort,
    TextFull,
    TextNarrow,
    #[expect(dead_code)]
    StandaloneTextShort,
    #[expect(dead_code)]
    StandaloneTextFull,
    LocalizedNumeric,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum SignStyle {
    Normal,
    Never,
    NotNegative,
    ExceedsPad,
    Always,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct FractionSpec {
    pub(crate) field: FractionField,
    pub(crate) min_width: usize,
    pub(crate) max_width: usize,
    pub(crate) decimal_point: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum FractionField {
    NanoOfSecond,
    #[expect(dead_code)]
    NanoOfDay,
    #[expect(dead_code)]
    MilliOfDay,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ZoneSpec {
    pub(crate) kind: ZoneField,
    pub(crate) width: usize,
    pub(crate) zero_as_z: bool,
    pub(crate) style: ZoneStyle,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum ZoneField {
    IsoOffset,
    Rfc822Offset,
    LocalizedOffset,
    ZoneId,
    ZoneName,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum ZoneStyle {
    Short,
    Full,
    Id,
}
