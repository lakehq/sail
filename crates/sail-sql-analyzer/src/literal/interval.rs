// SPDX-License-Identifier: Apache-2.0

use std::iter::once;
use std::str::FromStr;

use lazy_static::lazy_static;
use regex::{Captures, Regex};
use sail_common::datetime::calendar::{
    MICROS_PER_DAY, MICROS_PER_HOUR, MICROS_PER_MILLI as MICROS_PER_MILLISECOND, MICROS_PER_MINUTE,
    MICROS_PER_SECOND,
};
use sail_common::spec;
use sail_sql_parser::ast::data_type::{IntervalDayTimeUnit, IntervalYearMonthUnit};
use sail_sql_parser::ast::expression::{
    Expr, IntervalExpr, IntervalLiteral, IntervalQualifier, IntervalUnit, IntervalValueWithUnit,
};

use crate::error::{SqlError, SqlResult};
use crate::literal::utils::{Signed, extract_fraction_match, extract_match, parse_signed_value};
use crate::parser::parse_interval_literal;
use crate::value::from_ast_string;

fn create_regex(regex: Result<Regex, regex::Error>) -> Regex {
    #[expect(clippy::unwrap_used)]
    regex.unwrap()
}

lazy_static! {
    static ref INTERVAL_YEAR_REGEX: Regex =
        create_regex(Regex::new(r"(?-u)^\s*(?P<sign>[+-]?)(?P<year>[0-9]+)\s*$"));
    static ref INTERVAL_YEAR_TO_MONTH_REGEX: Regex = create_regex(Regex::new(
        r"(?-u)^\s*(?P<sign>[+-]?)(?P<year>[0-9]+)-(?P<month>[0-9]+)\s*$"
    ));
    static ref INTERVAL_MONTH_REGEX: Regex =
        create_regex(Regex::new(r"(?-u)^\s*(?P<sign>[+-]?)(?P<month>[0-9]+)\s*$"));
    static ref INTERVAL_DAY_REGEX: Regex =
        create_regex(Regex::new(r"(?-u)^\s*(?P<sign>[+-]?)(?P<day>[0-9]+)\s*$"));
    static ref INTERVAL_DAY_TO_HOUR_REGEX: Regex = create_regex(Regex::new(
        r"(?-u)^\s*(?P<sign>[+-]?)(?P<day>[0-9]+) (?P<hour>[0-9]{1,2})\s*$"
    ));
    static ref INTERVAL_DAY_TO_MINUTE_REGEX: Regex = create_regex(Regex::new(
        r"(?-u)^\s*(?P<sign>[+-]?)(?P<day>[0-9]+) (?P<hour>[0-9]{1,2}):(?P<minute>[0-9]{1,2})\s*$"
    ));
    static ref INTERVAL_DAY_TO_SECOND_REGEX: Regex = create_regex(Regex::new(
        r"(?-u)^\s*(?P<sign>[+-]?)(?P<day>[0-9]+) (?P<hour>[0-9]{1,2}):(?P<minute>[0-9]{1,2}):(?P<second>[0-9]{1,2})(?:[.](?P<fraction>[0-9]+))?\s*$"
    ));
    static ref INTERVAL_HOUR_REGEX: Regex =
        create_regex(Regex::new(r"(?-u)^\s*(?P<sign>[+-]?)(?P<hour>[0-9]+)\s*$"));
    static ref INTERVAL_HOUR_TO_MINUTE_REGEX: Regex = create_regex(Regex::new(
        r"(?-u)^\s*(?P<sign>[+-]?)(?P<hour>[0-9]+):(?P<minute>[0-9]{1,2})\s*$"
    ));
    static ref INTERVAL_HOUR_TO_SECOND_REGEX: Regex = create_regex(Regex::new(
        r"(?-u)^\s*(?P<sign>[+-]?)(?P<hour>[0-9]+):(?P<minute>[0-9]{1,2}):(?P<second>[0-9]{1,2})(?:[.](?P<fraction>[0-9]+))?\s*$"
    ));
    static ref INTERVAL_MINUTE_REGEX: Regex = create_regex(Regex::new(
        r"(?-u)^\s*(?P<sign>[+-]?)(?P<minute>[0-9]+)\s*$"
    ));
    static ref INTERVAL_MINUTE_TO_SECOND_REGEX: Regex = create_regex(Regex::new(
        r"(?-u)^\s*(?P<sign>[+-]?)(?P<minute>[0-9]+):(?P<second>[0-9]{1,2})(?:[.](?P<fraction>[0-9]+))?\s*$"
    ));
    static ref INTERVAL_SECOND_REGEX: Regex = create_regex(Regex::new(
        r"(?-u)^\s*(?P<sign>[+-]?)(?P<second>[0-9]+)(?:[.](?P<fraction>[0-9]+))?\s*$"
    ));
    static ref QUALIFIED_INTERVAL_LITERAL_REGEX: Regex = create_regex(Regex::new(
        r"(?i-u)^\s*INTERVAL\s+(?P<sign>[+-]?)'(?P<inner>(?u:[^']*))'\s+(?P<start>[A-Za-z]+)(?:\s+TO\s+(?P<end>[A-Za-z]+))?\s*$"
    ));
    static ref DECIMAL_SECOND_REGEX: Regex = create_regex(Regex::new(
        r"(?-u)^\s*(?P<sign>[+-]?)(?:(?P<second>[0-9]+)[.]?(?P<fraction>[0-9]+)?|[.](?P<point_fraction>[0-9]+))\s*$"
    ));
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum IntervalValue {
    YearMonth {
        months: i32,
        start_field: spec::IntervalFieldType,
        end_field: Option<spec::IntervalFieldType>,
    },
    Microsecond {
        microseconds: i64,
        start_field: spec::IntervalFieldType,
        end_field: Option<spec::IntervalFieldType>,
    },
    MonthDayNanosecond {
        months: i32,
        days: i32,
        nanoseconds: i64,
    },
}

impl From<IntervalValue> for spec::Literal {
    fn from(value: IntervalValue) -> Self {
        match value {
            IntervalValue::YearMonth {
                months,
                start_field,
                end_field,
            } => spec::Literal::IntervalYearMonth {
                months: Some(months),
                start_field: Some(start_field),
                end_field,
            },
            IntervalValue::Microsecond {
                microseconds,
                start_field,
                end_field,
            } => spec::Literal::IntervalDayTimeMicrosecond {
                microseconds: Some(microseconds),
                start_field: Some(start_field),
                end_field,
            },
            IntervalValue::MonthDayNanosecond {
                months,
                days,
                nanoseconds,
            } => spec::Literal::IntervalMonthDayNano {
                value: Some(spec::IntervalMonthDayNano {
                    months,
                    days,
                    nanoseconds,
                }),
            },
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) struct CalendarIntervalParts {
    pub months: i32,
    pub days: i32,
    pub microseconds: i64,
}

type IntervalFieldBounds = (
    Option<spec::IntervalFieldType>,
    Option<spec::IntervalFieldType>,
);

/// Parses a SQL `INTERVAL` AST into pre-collapse `CalendarInterval` components
/// `(months, days, microseconds)` matching Spark's `AstBuilder.parseIntervalLiteral`
/// (`hours >= 24` in multi-unit literals remain in `microseconds` without folding into `days`).
/// Returns `Ok(None)` for unqualified string literals (`INTERVAL '1 hour'`), which have no unit.
pub(crate) fn parse_calendar_interval_parts(
    interval: IntervalExpr,
) -> SqlResult<Option<CalendarIntervalParts>> {
    match interval {
        IntervalExpr::Standard { value, qualifier } => {
            let qualifier = from_ast_interval_qualifier(qualifier)?;
            match parse_standard_interval(value, qualifier, false)? {
                IntervalValue::YearMonth { months, .. } => Ok(Some(CalendarIntervalParts {
                    months,
                    days: 0,
                    microseconds: 0,
                })),
                IntervalValue::Microsecond { microseconds, .. } => {
                    let days = i32::try_from(microseconds / MICROS_PER_DAY)
                        .map_err(|_| SqlError::invalid("interval"))?;
                    Ok(Some(CalendarIntervalParts {
                        months: 0,
                        days,
                        microseconds: microseconds % MICROS_PER_DAY,
                    }))
                }
                IntervalValue::MonthDayNanosecond { .. } => Err(SqlError::invalid("interval")),
            }
        }
        IntervalExpr::MultiUnit { head, tail } => {
            let (parts, _, _) = parse_multi_units(head, tail)?;
            Ok(Some(parts))
        }
        IntervalExpr::Literal(_) => Ok(None),
    }
}

pub fn from_ast_signed_interval(value: Signed<IntervalExpr>) -> SqlResult<IntervalValue> {
    // TODO: support the legacy calendar interval when `spark.sql.legacy.interval.enabled` is `true`
    let negated = value.is_negative();
    let interval = value.into_inner();
    match interval {
        IntervalExpr::Standard { value, qualifier } => {
            let qualifier = from_ast_interval_qualifier(qualifier)?;
            parse_standard_interval(value, qualifier, negated)
        }
        IntervalExpr::MultiUnit { head, tail } => {
            let (parts, year_month_fields, day_time_fields) = parse_multi_units(head, tail)?;
            let apply_neg_i32 = |v: i32| {
                if negated {
                    v.checked_neg().ok_or_else(|| SqlError::invalid("interval"))
                } else {
                    Ok(v)
                }
            };
            let apply_neg_i64 = |v: i64| {
                if negated {
                    v.checked_neg().ok_or_else(|| SqlError::invalid("interval"))
                } else {
                    Ok(v)
                }
            };
            match (year_month_fields.0.is_some(), day_time_fields.0.is_some()) {
                (true, false) => Ok(IntervalValue::YearMonth {
                    months: apply_neg_i32(parts.months)?,
                    start_field: year_month_fields
                        .0
                        .unwrap_or(spec::IntervalFieldType::Month),
                    end_field: year_month_fields.1,
                }),
                (true, true) => {
                    let months = apply_neg_i32(parts.months)?;
                    let days = apply_neg_i32(parts.days)?;
                    let microseconds = apply_neg_i64(parts.microseconds)?;
                    let overflow = || {
                        SqlError::invalid(
                            "[INTERVAL_ARITHMETIC_OVERFLOW] Interval arithmetic overflow.",
                        )
                    };
                    let (days, nanoseconds) = match microseconds.checked_mul(1_000) {
                        Some(nanoseconds) => (days, nanoseconds),
                        None => {
                            let extra_days = i32::try_from(microseconds / MICROS_PER_DAY)
                                .map_err(|_| overflow())?;
                            let days = days.checked_add(extra_days).ok_or_else(overflow)?;
                            let nanoseconds = (microseconds % MICROS_PER_DAY) * 1_000;
                            (days, nanoseconds)
                        }
                    };
                    Ok(IntervalValue::MonthDayNanosecond {
                        months,
                        days,
                        nanoseconds,
                    })
                }
                (false, _) => {
                    let error = || SqlError::invalid("multi-unit interval");
                    let collapsed_i128 = i128::from(parts.days)
                        .checked_mul(i128::from(MICROS_PER_DAY))
                        .and_then(|d| d.checked_add(i128::from(parts.microseconds)))
                        .ok_or_else(error)?;
                    let collapsed = i64::try_from(collapsed_i128).map_err(|_| error())?;
                    Ok(IntervalValue::Microsecond {
                        microseconds: apply_neg_i64(collapsed)?,
                        start_field: day_time_fields.0.unwrap_or(spec::IntervalFieldType::Second),
                        end_field: day_time_fields.1,
                    })
                }
            }
        }
        IntervalExpr::Literal(value) => {
            parse_unqualified_interval_string(&from_ast_string(value)?, negated)
        }
    }
}

struct TrimmedI128(i128);

impl FromStr for TrimmedI128 {
    type Err = std::num::ParseIntError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.trim_ascii().parse::<i128>().map(Self)
    }
}

fn parse_signed_i128(expr: Expr) -> SqlResult<i128> {
    let signed: Signed<TrimmedI128> = parse_signed_value(expr)?;
    let negated = signed.is_negative();
    let value = signed.into_inner().0;
    if negated {
        value
            .checked_neg()
            .ok_or_else(|| SqlError::invalid("interval"))
    } else {
        Ok(value)
    }
}

struct DecimalSecond {
    seconds: u64,
    microseconds: u32,
}

impl FromStr for Signed<DecimalSecond> {
    type Err = SqlError;

    fn from_str(s: &str) -> SqlResult<Self> {
        let error = || SqlError::invalid(format!("second: {s:?}"));
        let captures = DECIMAL_SECOND_REGEX.captures(s).ok_or_else(error)?;
        let fraction_group = if captures.name("point_fraction").is_some() {
            "point_fraction"
        } else {
            "fraction"
        };
        if captures
            .name(fraction_group)
            .is_some_and(|m| m.as_str().len() > 9)
        {
            return Err(SqlError::invalid(format!(
                "[INVALID_INTERVAL_FORMAT.INVALID_PRECISION] Error parsing '{s}' to interval. \
                Interval can only support nanosecond precision, '{s}' is out of range."
            )));
        }
        let negated = captures.name("sign").map(|m| m.as_str()) == Some("-");
        let seconds: u64 = extract_match(&captures, "second", error)?.unwrap_or(0);
        let microseconds: u32 =
            extract_fraction_match(&captures, fraction_group, 6, error)?.unwrap_or(0);
        let value = DecimalSecond {
            seconds,
            microseconds,
        };
        if negated {
            Ok(Signed::Negative(value))
        } else {
            Ok(Signed::Positive(value))
        }
    }
}

fn parse_interval_year_month_captures(
    s: &str,
    captures: &Captures<'_>,
    negated: bool,
    start_field: spec::IntervalFieldType,
) -> SqlResult<i32> {
    let error = || SqlError::invalid(format!("interval: {s}"));
    let negated = negated ^ (captures.name("sign").map(|m| m.as_str()) == Some("-"));
    let years: i128 = extract_match(captures, "year", error)?.unwrap_or(0);
    let months: i128 = extract_match(captures, "month", error)?.unwrap_or(0);
    if start_field == spec::IntervalFieldType::Year && months > 11 {
        return Err(SqlError::invalid(format!(
            "[INVALID_INTERVAL_FORMAT.INTERVAL_PARSING] Error parsing '{s}' to interval. \
            requirement failed: month {months} outside range [0, 11]"
        )));
    }
    let total = years
        .checked_mul(12)
        .and_then(|y| y.checked_add(months))
        .ok_or_else(error)?;
    let signed_total = if negated {
        total.checked_neg().ok_or_else(error)?
    } else {
        total
    };
    i32::try_from(signed_total).map_err(|_| error())
}

fn parse_interval_day_time_captures(
    s: &str,
    captures: &Captures<'_>,
    negated: bool,
    start_field: spec::IntervalFieldType,
) -> SqlResult<i64> {
    let error = || SqlError::invalid(format!("interval: {s}"));
    if captures
        .name("fraction")
        .is_some_and(|m| m.as_str().len() > 9)
    {
        return Err(SqlError::invalid(format!(
            "[INVALID_INTERVAL_FORMAT.INVALID_PRECISION] Error parsing '{s}' to interval. \
            Interval can only support nanosecond precision, '{s}' is out of range."
        )));
    }
    let negated = negated ^ (captures.name("sign").map(|m| m.as_str()) == Some("-"));
    let days: i128 = extract_match(captures, "day", error)?.unwrap_or(0);
    let hours: i128 = extract_match(captures, "hour", error)?.unwrap_or(0);
    let minutes: i128 = extract_match(captures, "minute", error)?.unwrap_or(0);
    let seconds: i128 = extract_match(captures, "second", error)?.unwrap_or(0);
    let microseconds: i128 = extract_fraction_match(captures, "fraction", 6, error)?.unwrap_or(0);
    if start_field < spec::IntervalFieldType::Hour && hours > 23 {
        return Err(SqlError::invalid(format!(
            "[INVALID_INTERVAL_FORMAT.DAY_TIME_PARSING] Error parsing '{s}' to interval. \
            Error parsing interval day-time string: requirement failed: hour {hours} outside range [0, 23]."
        )));
    }
    if start_field < spec::IntervalFieldType::Minute && minutes > 59 {
        return Err(SqlError::invalid(format!(
            "[INVALID_INTERVAL_FORMAT.DAY_TIME_PARSING] Error parsing '{s}' to interval. \
            Error parsing interval day-time string: requirement failed: minute {minutes} outside range [0, 59]."
        )));
    }
    if start_field < spec::IntervalFieldType::Second && seconds > 59 {
        return Err(SqlError::invalid(format!(
            "[INVALID_INTERVAL_FORMAT.DAY_TIME_PARSING] Error parsing '{s}' to interval. \
            Error parsing interval day-time string: requirement failed: second {seconds} outside range [0, 59]."
        )));
    }
    let total = days
        .checked_mul(i128::from(MICROS_PER_DAY))
        .and_then(|v| {
            hours
                .checked_mul(i128::from(MICROS_PER_HOUR))
                .and_then(|h| v.checked_add(h))
        })
        .and_then(|v| {
            minutes
                .checked_mul(i128::from(MICROS_PER_MINUTE))
                .and_then(|m| v.checked_add(m))
        })
        .and_then(|v| {
            seconds
                .checked_mul(i128::from(MICROS_PER_SECOND))
                .and_then(|sec| v.checked_add(sec))
        })
        .and_then(|v| v.checked_add(microseconds))
        .ok_or_else(error)?;
    let signed_total = if negated {
        total.checked_neg().ok_or_else(error)?
    } else {
        total
    };
    i64::try_from(signed_total).map_err(|_| error())
}

fn interval_regex(
    start: spec::IntervalFieldType,
    end: spec::IntervalFieldType,
) -> SqlResult<&'static Regex> {
    use spec::IntervalFieldType::{Day, Hour, Minute, Month, Second, Year};

    match (start, end) {
        (Year, Year) => Ok(&*INTERVAL_YEAR_REGEX),
        (Year, Month) => Ok(&*INTERVAL_YEAR_TO_MONTH_REGEX),
        (Month, Month) => Ok(&*INTERVAL_MONTH_REGEX),
        (Day, Day) => Ok(&*INTERVAL_DAY_REGEX),
        (Day, Hour) => Ok(&*INTERVAL_DAY_TO_HOUR_REGEX),
        (Day, Minute) => Ok(&*INTERVAL_DAY_TO_MINUTE_REGEX),
        (Day, Second) => Ok(&*INTERVAL_DAY_TO_SECOND_REGEX),
        (Hour, Hour) => Ok(&*INTERVAL_HOUR_REGEX),
        (Hour, Minute) => Ok(&*INTERVAL_HOUR_TO_MINUTE_REGEX),
        (Hour, Second) => Ok(&*INTERVAL_HOUR_TO_SECOND_REGEX),
        (Minute, Minute) => Ok(&*INTERVAL_MINUTE_REGEX),
        (Minute, Second) => Ok(&*INTERVAL_MINUTE_TO_SECOND_REGEX),
        (Second, Second) => Ok(&*INTERVAL_SECOND_REGEX),
        _ => Err(SqlError::invalid("interval qualifier")),
    }
}

fn parse_qualified_interval_captures(
    value: &str,
    captures: &Captures<'_>,
    qualifier: spec::SparkIntervalMetadata,
    negated: bool,
) -> SqlResult<IntervalValue> {
    let start = qualifier.start_field();
    let end = qualifier.end_field();
    let end_field = (start != end).then_some(end);
    match qualifier {
        spec::SparkIntervalMetadata::YearMonth { .. } => Ok(IntervalValue::YearMonth {
            months: parse_interval_year_month_captures(value, captures, negated, start)?,
            start_field: start,
            end_field,
        }),
        spec::SparkIntervalMetadata::DayTime { .. } => Ok(IntervalValue::Microsecond {
            microseconds: parse_interval_day_time_captures(value, captures, negated, start)?,
            start_field: start,
            end_field,
        }),
    }
}

fn parse_qualified_unit(unit: &str) -> Option<spec::IntervalFieldType> {
    use spec::IntervalFieldType::{Day, Hour, Minute, Month, Second, Year};

    if unit.eq_ignore_ascii_case("YEAR") {
        Some(Year)
    } else if unit.eq_ignore_ascii_case("MONTH") {
        Some(Month)
    } else if unit.eq_ignore_ascii_case("DAY") {
        Some(Day)
    } else if unit.eq_ignore_ascii_case("HOUR") {
        Some(Hour)
    } else if unit.eq_ignore_ascii_case("MINUTE") {
        Some(Minute)
    } else if unit.eq_ignore_ascii_case("SECOND") {
        Some(Second)
    } else {
        None
    }
}

/// Parses an interval string using the target type's qualifiers for bare values.
/// Explicit interval literals must have the same qualifiers as the target.
pub fn parse_interval_with_qualifier(
    value: &str,
    qualifier: spec::SparkIntervalMetadata,
) -> SqlResult<IntervalValue> {
    let start = qualifier.start_field();
    let end = qualifier.end_field();
    let regex = interval_regex(start, end)?;
    if let Some(captures) = regex.captures(value) {
        return parse_qualified_interval_captures(value, &captures, qualifier, false);
    }

    let Some(lit_captures) = QUALIFIED_INTERVAL_LITERAL_REGEX.captures(value) else {
        return Err(SqlError::invalid(format!("interval: {value}")));
    };
    let Some(lit_start) = lit_captures
        .name("start")
        .and_then(|m| parse_qualified_unit(m.as_str()))
    else {
        return Err(SqlError::invalid(format!("interval: {value}")));
    };
    let lit_end = match lit_captures.name("end") {
        Some(end_match) => {
            let Some(lit_end) = parse_qualified_unit(end_match.as_str()) else {
                return Err(SqlError::invalid(format!("interval: {value}")));
            };
            let valid_pair = matches!(
                (lit_start, lit_end),
                (
                    spec::IntervalFieldType::Year,
                    spec::IntervalFieldType::Month
                ) | (
                    spec::IntervalFieldType::Day,
                    spec::IntervalFieldType::Hour
                        | spec::IntervalFieldType::Minute
                        | spec::IntervalFieldType::Second
                ) | (
                    spec::IntervalFieldType::Hour,
                    spec::IntervalFieldType::Minute | spec::IntervalFieldType::Second
                ) | (
                    spec::IntervalFieldType::Minute,
                    spec::IntervalFieldType::Second
                )
            );
            if !valid_pair {
                return Err(SqlError::invalid(format!("interval: {value}")));
            }
            lit_end
        }
        None => lit_start,
    };
    if lit_start != start || lit_end != end {
        return Err(SqlError::invalid(format!(
            "interval does not match target qualifier: {value}"
        )));
    }
    let inner = lit_captures.name("inner").map_or("", |m| m.as_str());
    if inner != inner.trim() {
        return Err(SqlError::invalid(format!("interval: {value}")));
    }
    let negated = lit_captures.name("sign").map(|m| m.as_str()) == Some("-");
    let Some(inner_captures) = regex.captures(inner) else {
        return Err(SqlError::invalid(format!("interval: {value}")));
    };
    parse_qualified_interval_captures(inner, &inner_captures, qualifier, negated)
}

fn from_ast_interval_qualifier(
    qualifier: IntervalQualifier,
) -> SqlResult<spec::SparkIntervalMetadata> {
    match qualifier {
        IntervalQualifier::YearMonth(start, end) => {
            let map = |u: IntervalYearMonthUnit| match u {
                IntervalYearMonthUnit::Year(_) => spec::YearMonthIntervalField::Year,
                IntervalYearMonthUnit::Month(_) => spec::YearMonthIntervalField::Month,
            };
            let start_field = map(start);
            let end_field = match end {
                Some((_, e)) => {
                    let end_field = map(e);
                    if start_field >= end_field {
                        return Err(SqlError::invalid("interval qualifier"));
                    }
                    end_field
                }
                None => start_field,
            };
            Ok(spec::SparkIntervalMetadata::YearMonth {
                start_field,
                end_field,
            })
        }
        IntervalQualifier::DayTime(start, end) => {
            let map = |u: IntervalDayTimeUnit| match u {
                IntervalDayTimeUnit::Day(_) => spec::DayTimeIntervalField::Day,
                IntervalDayTimeUnit::Hour(_) => spec::DayTimeIntervalField::Hour,
                IntervalDayTimeUnit::Minute(_) => spec::DayTimeIntervalField::Minute,
                IntervalDayTimeUnit::Second(_) => spec::DayTimeIntervalField::Second,
            };
            let start_field = map(start);
            let end_field = match end {
                Some((_, e)) => {
                    let end_field = map(e);
                    if start_field >= end_field {
                        return Err(SqlError::invalid("interval qualifier"));
                    }
                    end_field
                }
                None => start_field,
            };
            Ok(spec::SparkIntervalMetadata::DayTime {
                start_field,
                end_field,
            })
        }
    }
}

fn parse_standard_interval(
    value: Expr,
    qualifier: spec::SparkIntervalMetadata,
    negated: bool,
) -> SqlResult<IntervalValue> {
    let signed: Signed<String> = parse_signed_value(value)?;
    let negated = signed.is_negative() ^ negated;
    let value = signed.into_inner();
    let regex = interval_regex(qualifier.start_field(), qualifier.end_field())?;
    let captures = regex
        .captures(&value)
        .ok_or_else(|| SqlError::invalid(format!("interval: {value}")))?;
    parse_qualified_interval_captures(&value, &captures, qualifier, negated)
}

fn add_scaled_i32(acc: &mut i32, value: Expr, factor: i128) -> SqlResult<()> {
    let error = || SqlError::invalid("multi-unit interval");
    let delta = parse_signed_i128(value)?
        .checked_mul(factor)
        .and_then(|v| i32::try_from(v).ok())
        .ok_or_else(error)?;
    *acc = acc.checked_add(delta).ok_or_else(error)?;
    Ok(())
}

fn add_scaled_i64(acc: &mut i64, value: Expr, factor: i128) -> SqlResult<()> {
    let error = || SqlError::invalid("multi-unit interval");
    let delta = parse_signed_i128(value)?
        .checked_mul(factor)
        .and_then(|v| i64::try_from(v).ok())
        .ok_or_else(error)?;
    *acc = acc.checked_add(delta).ok_or_else(error)?;
    Ok(())
}

fn parse_multi_units(
    head: IntervalValueWithUnit,
    tail: Vec<IntervalValueWithUnit>,
) -> SqlResult<(
    CalendarIntervalParts,
    IntervalFieldBounds,
    IntervalFieldBounds,
)> {
    let error = || SqlError::invalid("multi-unit interval");
    let mut months = 0i32;
    let mut days = 0i32;
    let mut microseconds = 0i64;
    let mut year_month_fields = (None, None);
    let mut day_time_fields = (None, None);

    for IntervalValueWithUnit { value, unit } in once(head).chain(tail) {
        match unit {
            IntervalUnit::Year(_) | IntervalUnit::Years(_) => {
                extend_interval_fields(&mut year_month_fields, spec::IntervalFieldType::Year);
                add_scaled_i32(&mut months, value, 12)?;
            }
            IntervalUnit::Month(_) | IntervalUnit::Months(_) => {
                extend_interval_fields(&mut year_month_fields, spec::IntervalFieldType::Month);
                add_scaled_i32(&mut months, value, 1)?;
            }
            IntervalUnit::Week(_) | IntervalUnit::Weeks(_) => {
                extend_interval_fields(&mut day_time_fields, spec::IntervalFieldType::Day);
                add_scaled_i32(&mut days, value, 7)?;
            }
            IntervalUnit::Day(_) | IntervalUnit::Days(_) => {
                extend_interval_fields(&mut day_time_fields, spec::IntervalFieldType::Day);
                add_scaled_i32(&mut days, value, 1)?;
            }
            IntervalUnit::Hour(_) | IntervalUnit::Hours(_) => {
                extend_interval_fields(&mut day_time_fields, spec::IntervalFieldType::Hour);
                add_scaled_i64(&mut microseconds, value, i128::from(MICROS_PER_HOUR))?;
            }
            IntervalUnit::Minute(_) | IntervalUnit::Minutes(_) => {
                extend_interval_fields(&mut day_time_fields, spec::IntervalFieldType::Minute);
                add_scaled_i64(&mut microseconds, value, i128::from(MICROS_PER_MINUTE))?;
            }
            IntervalUnit::Second(_) | IntervalUnit::Seconds(_) => {
                extend_interval_fields(&mut day_time_fields, spec::IntervalFieldType::Second);
                let value: Signed<DecimalSecond> = parse_signed_value(value)?;
                let negated = value.is_negative();
                let DecimalSecond {
                    seconds,
                    microseconds: frac_micros,
                } = value.into_inner();
                let total = i128::from(seconds)
                    .checked_mul(i128::from(MICROS_PER_SECOND))
                    .and_then(|v| v.checked_add(i128::from(frac_micros)))
                    .ok_or_else(error)?;
                let signed_total = if negated {
                    total.checked_neg().ok_or_else(error)?
                } else {
                    total
                };
                let delta = i64::try_from(signed_total).map_err(|_| error())?;
                microseconds = microseconds.checked_add(delta).ok_or_else(error)?;
            }
            IntervalUnit::Millisecond(_) | IntervalUnit::Milliseconds(_) => {
                extend_interval_fields(&mut day_time_fields, spec::IntervalFieldType::Second);
                add_scaled_i64(&mut microseconds, value, i128::from(MICROS_PER_MILLISECOND))?;
            }
            IntervalUnit::Microsecond(_) | IntervalUnit::Microseconds(_) => {
                extend_interval_fields(&mut day_time_fields, spec::IntervalFieldType::Second);
                add_scaled_i64(&mut microseconds, value, 1)?;
            }
        }
    }

    Ok((
        CalendarIntervalParts {
            months,
            days,
            microseconds,
        },
        year_month_fields,
        day_time_fields,
    ))
}

fn extend_interval_fields(
    fields: &mut (
        Option<spec::IntervalFieldType>,
        Option<spec::IntervalFieldType>,
    ),
    field: spec::IntervalFieldType,
) {
    let previous_end = fields.1.or(fields.0);
    let start = fields.0.map_or(field, |start| start.min(field));
    let end = previous_end.map_or(field, |end| end.max(field));
    fields.0 = Some(start);
    fields.1 = (start != end).then_some(end);
}

pub(crate) fn parse_unqualified_interval_string(
    s: &str,
    negated: bool,
) -> SqlResult<IntervalValue> {
    let IntervalLiteral {
        interval: _,
        value: interval,
    } = parse_interval_literal(s)?;
    let value = if negated {
        Signed::Negative(interval)
    } else {
        Signed::Positive(interval)
    };
    from_ast_signed_interval(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_interval() -> SqlResult<()> {
        let parse = parse_unqualified_interval_string;

        assert!(parse("178956970 year 7 month", false).is_ok());
        assert!(parse("178956970 year 7 month", true).is_ok());
        assert!(parse("178956970 year 8 month", false).is_err());
        assert!(parse("178956970 year 8 month", true).is_err());
        assert!(parse("-178956970 year -8 month", false).is_ok());
        assert!(parse("-178956970 year -8 month", true).is_err());
        assert!(parse("-178956970 year -9 month", false).is_err());
        assert!(parse("-178956970 year -9 month", true).is_err());

        assert!(parse("'178956970-7' year to month", false).is_ok());
        assert!(parse("'178956970-7' year to month", true).is_ok());
        assert!(parse("'178956970-8' year to month", false).is_err());
        let minimum_year_month = IntervalValue::YearMonth {
            months: i32::MIN,
            start_field: spec::IntervalFieldType::Year,
            end_field: Some(spec::IntervalFieldType::Month),
        };
        assert_eq!(
            parse("'178956970-8' year to month", true)?,
            minimum_year_month
        );
        assert_eq!(
            parse("-'178956970-8' year to month", false)?,
            minimum_year_month
        );
        assert!(parse("-'178956970-8' year to month", true).is_err());
        assert!(parse("-'178956970-9' year to month", false).is_err());
        assert!(parse("-'178956970-9' year to month", true).is_err());

        assert_eq!(
            parse("'-2-1' year to month", false)?,
            parse("'2-1' year to month", true)?
        );
        assert_eq!(
            parse("'-2-1' year to month", false)?,
            parse("-'2-1' year to month", false)?
        );
        assert_eq!(
            parse("'-2-1' year to month", false)?,
            parse("-2 year -1 month", false)?
        );

        assert!(parse("106751991 day 14454775807 microsecond", false).is_ok());
        assert!(parse("106751991 day 14454775807 microsecond", true).is_ok());
        assert!(parse("106751991 day 14454775808 microsecond", false).is_err());
        assert!(parse("106751991 day 14454775808 microsecond", true).is_err());
        assert!(parse("-106751991 day -14454775808 microsecond", false).is_ok());
        assert!(parse("-106751991 day -14454775808 microsecond", true).is_err());
        assert!(parse("-106751991 day -14454775809 microsecond", false).is_err());
        assert!(parse("-106751991 day -14454775809 microsecond", true).is_err());

        assert!(parse("'106751991 04:00:54.775807' day to second", false).is_ok());
        assert!(parse("'106751991 04:00:54.775807' day to second", true).is_ok());
        assert!(parse("'106751991 04:00:54.775808' day to second", false).is_err());
        let minimum_day_time = IntervalValue::Microsecond {
            microseconds: i64::MIN,
            start_field: spec::IntervalFieldType::Day,
            end_field: Some(spec::IntervalFieldType::Second),
        };
        assert_eq!(
            parse("'106751991 04:00:54.775808' day to second", true)?,
            minimum_day_time
        );
        assert_eq!(
            parse("-'106751991 04:00:54.775808' day to second", false)?,
            minimum_day_time
        );
        assert!(parse("-'106751991 04:00:54.775808' day to second", true).is_err());
        assert!(parse("-'106751991 04:00:54.775809' day to second", false).is_err());
        assert!(parse("-'106751991 04:00:54.775809' day to second", true).is_err());

        assert_eq!(
            parse("'-1 2:3:4.567890' day to second", false)?,
            parse("'1 2:3:4.567890' day to second", true)?
        );
        assert_eq!(
            parse("'-1 2:3:4.567890' day to second", false)?,
            parse("-'1 2:3:4.567890' day to second", false)?
        );
        assert_eq!(
            parse("'-1 2:3:4.567890' day to second", false)?,
            parse(
                "-1 day -2 hour -3 minute -4 second -567 millisecond -890 microsecond",
                false
            )?
        );
        Ok(())
    }

    #[test]
    fn test_parse_unqualified_interval_string() -> SqlResult<()> {
        assert!(parse_unqualified_interval_string("1", false).is_err());
        assert!(parse_unqualified_interval_string("1 month", false).is_ok());
        assert_eq!(
            parse_unqualified_interval_string("1 month", true)?,
            parse_unqualified_interval_string("-1 month", false)?
        );
        assert_eq!(
            parse_unqualified_interval_string("1 hour 2 seconds", false)?,
            parse_unqualified_interval_string("-1 hour -2 seconds", true)?
        );
        Ok(())
    }

    #[test]
    fn test_preserves_interval_fields() -> SqlResult<()> {
        assert_eq!(
            parse_unqualified_interval_string("'2-3' year to month", false)?,
            IntervalValue::YearMonth {
                months: 27,
                start_field: spec::IntervalFieldType::Year,
                end_field: Some(spec::IntervalFieldType::Month),
            }
        );
        assert_eq!(
            parse_unqualified_interval_string("'2 03:04:05.006007' day to second", false)?,
            IntervalValue::Microsecond {
                microseconds: (((2 * 24 + 3) * 60 + 4) * 60 + 5) * 1_000_000 + 6_007,
                start_field: spec::IntervalFieldType::Day,
                end_field: Some(spec::IntervalFieldType::Second),
            }
        );
        assert_eq!(
            parse_unqualified_interval_string("1 hour 2 seconds", false)?,
            IntervalValue::Microsecond {
                microseconds: 3_602_000_000,
                start_field: spec::IntervalFieldType::Hour,
                end_field: Some(spec::IntervalFieldType::Second),
            }
        );
        Ok(())
    }

    #[test]
    fn test_zero_multi_unit_interval_preserves_family() -> SqlResult<()> {
        assert_eq!(
            parse_unqualified_interval_string("0 year 0 month", false)?,
            IntervalValue::YearMonth {
                months: 0,
                start_field: spec::IntervalFieldType::Year,
                end_field: Some(spec::IntervalFieldType::Month),
            }
        );
        assert_eq!(
            parse_unqualified_interval_string("0 day 0 second", false)?,
            IntervalValue::Microsecond {
                microseconds: 0,
                start_field: spec::IntervalFieldType::Day,
                end_field: Some(spec::IntervalFieldType::Second),
            }
        );
        assert_eq!(
            parse_unqualified_interval_string("0 year 0 day", false)?,
            IntervalValue::MonthDayNanosecond {
                months: 0,
                days: 0,
                nanoseconds: 0,
            }
        );
        assert_eq!(
            parse_unqualified_interval_string("1 month 1 hour", false)?,
            IntervalValue::MonthDayNanosecond {
                months: 1,
                days: 0,
                nanoseconds: 3_600_000_000_000,
            }
        );
        Ok(())
    }
}
