// SPDX-License-Identifier: Apache-2.0

use lazy_static::lazy_static;
use regex::Regex;
use sail_common::spec;
use sail_sql_parser::ast::expression::{
    AtomExpr, Expr, IntervalExpr, IntervalLiteral, IntervalQualifier, IntervalTailUnit,
    IntervalUnit, IntervalValueWithUnit, UnaryOperator,
};
use sail_sql_parser::ast::literal::NumberLiteral;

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
        create_regex(Regex::new(r"^\s*(?P<sign>[+-]?)(?P<year>\d+)\s*$"));
    static ref INTERVAL_YEAR_TO_MONTH_REGEX: Regex = create_regex(Regex::new(
        r"^\s*(?P<sign>[+-]?)(?P<year>\d+)-(?P<month>\d+)\s*$"
    ));
    static ref INTERVAL_MONTH_REGEX: Regex =
        create_regex(Regex::new(r"^\s*(?P<sign>[+-]?)(?P<month>\d+)\s*$"));
    static ref INTERVAL_DAY_REGEX: Regex =
        create_regex(Regex::new(r"^\s*(?P<sign>[+-]?)(?P<day>\d+)\s*$"));
    static ref INTERVAL_DAY_TO_HOUR_REGEX: Regex = create_regex(Regex::new(
        r"^\s*(?P<sign>[+-]?)(?P<day>\d+)\s+(?P<hour>\d+)\s*$"
    ));
    static ref INTERVAL_DAY_TO_MINUTE_REGEX: Regex = create_regex(Regex::new(
        r"^\s*(?P<sign>[+-]?)(?P<day>\d+)\s+(?P<hour>\d+):(?P<minute>\d+)\s*$"
    ));
    static ref INTERVAL_DAY_TO_SECOND_REGEX: Regex = create_regex(Regex::new(
        r"^\s*(?P<sign>[+-]?)(?P<day>\d+)\s+(?P<hour>\d+):(?P<minute>\d+):(?P<second>\d+)[.]?(?P<fraction>\d+)?\s*$"
    ));
    static ref INTERVAL_HOUR_REGEX: Regex =
        create_regex(Regex::new(r"^\s*(?P<sign>[+-]?)(?P<hour>\d+)\s*$"));
    static ref INTERVAL_HOUR_TO_MINUTE_REGEX: Regex = create_regex(Regex::new(
        r"^\s*(?P<sign>[+-]?)(?P<hour>\d+):(?P<minute>\d+)\s*$"
    ));
    static ref INTERVAL_HOUR_TO_SECOND_REGEX: Regex = create_regex(Regex::new(
        r"^\s*(?P<sign>[+-]?)(?P<hour>\d+):(?P<minute>\d+):(?P<second>\d+)[.]?(?P<fraction>\d+)?\s*$"
    ));
    static ref INTERVAL_MINUTE_REGEX: Regex =
        create_regex(Regex::new(r"^\s*(?P<sign>[+-]?)(?P<minute>\d+)\s*$"));
    static ref INTERVAL_MINUTE_TO_SECOND_REGEX: Regex = create_regex(Regex::new(
        r"^\s*(?P<sign>[+-]?)(?P<minute>\d+):(?P<second>\d+)[.]?(?P<fraction>\d+)?\s*$"
    ));
    static ref INTERVAL_SECOND_REGEX: Regex = create_regex(Regex::new(
        r"^\s*(?P<sign>[+-]?)(?P<second>\d+)[.]?(?P<fraction>\d+)?\s*$"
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

const MICROS_PER_MILLISECOND: i64 = 1_000;
const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_MINUTE: i64 = 60 * MICROS_PER_SECOND;
const MICROS_PER_HOUR: i64 = 60 * MICROS_PER_MINUTE;
const MICROS_PER_DAY: i64 = 24 * MICROS_PER_HOUR;

fn arithmetic_exception(input: &str) -> SqlError {
    SqlError::invalid(format!(
        "[INVALID_INTERVAL_FORMAT.ARITHMETIC_EXCEPTION] Error parsing '{input}' to interval. \
        Uncaught arithmetic exception while parsing '{input}'."
    ))
}

fn single_from_to_unit_error() -> SqlError {
    SqlError::invalid(
        "[_LEGACY_ERROR_TEMP_0024] Can only have a single from-to unit in the interval literal syntax.",
    )
}

fn interval_unit_name(unit: &IntervalUnit) -> &'static str {
    match unit {
        IntervalUnit::Year(_) => "year",
        IntervalUnit::Years(_) => "years",
        IntervalUnit::Month(_) => "month",
        IntervalUnit::Months(_) => "months",
        IntervalUnit::Week(_) => "week",
        IntervalUnit::Weeks(_) => "weeks",
        IntervalUnit::Day(_) => "day",
        IntervalUnit::Days(_) => "days",
        IntervalUnit::Hour(_) => "hour",
        IntervalUnit::Hours(_) => "hours",
        IntervalUnit::Minute(_) => "minute",
        IntervalUnit::Minutes(_) => "minutes",
        IntervalUnit::Second(_) => "second",
        IntervalUnit::Seconds(_) => "seconds",
        IntervalUnit::Millisecond(_) => "millisecond",
        IntervalUnit::Milliseconds(_) => "milliseconds",
        IntervalUnit::Microsecond(_) => "microsecond",
        IntervalUnit::Microseconds(_) => "microseconds",
        IntervalUnit::Nanosecond(_) => "nanosecond",
        IntervalUnit::Nanoseconds(_) => "nanoseconds",
    }
}

/// Parses a SQL `INTERVAL` AST into pre-collapse `CalendarInterval` components
/// `(months, days, microseconds)` matching Spark's `AstBuilder.parseIntervalLiteral`
/// (`hours >= 24` in multi-unit literals remain in `microseconds` without folding into `days`).
pub fn parse_calendar_interval(
    interval: IntervalExpr,
    negated: bool,
) -> SqlResult<(i32, i32, i64)> {
    match interval {
        IntervalExpr::Standard {
            value,
            qualifier,
            tail,
        } => {
            if !tail.is_empty() {
                return Err(single_from_to_unit_error());
            }
            let (raw_str, value_negated) = extract_standard_interval_string(value, &qualifier)?;
            let kind = from_ast_interval_qualifier(&qualifier, &raw_str)?;
            match from_ast_standard_interval_str(&raw_str, kind, negated ^ value_negated)? {
                IntervalValue::YearMonth { months, .. } => Ok((months, 0, 0)),
                IntervalValue::Microsecond { microseconds, .. } => {
                    let days = i32::try_from(microseconds / MICROS_PER_DAY)
                        .map_err(|_| arithmetic_exception(&raw_str))?;
                    let rem_micros = microseconds % MICROS_PER_DAY;
                    Ok((0, days, rem_micros))
                }
                IntervalValue::MonthDayNanosecond {
                    months,
                    days,
                    nanoseconds,
                } => Ok((months, days, nanoseconds / 1_000)),
            }
        }
        IntervalExpr::MultiUnit { head, tail } => {
            let (months, days, microseconds, _, _) = parse_multi_units_raw(head, tail)?;
            let months = if negated {
                months
                    .checked_neg()
                    .ok_or_else(|| arithmetic_exception("interval"))?
            } else {
                months
            };
            let days = if negated {
                days.checked_neg()
                    .ok_or_else(|| arithmetic_exception("interval"))?
            } else {
                days
            };
            let microseconds = if negated {
                microseconds
                    .checked_neg()
                    .ok_or_else(|| arithmetic_exception("interval"))?
            } else {
                microseconds
            };
            Ok((months, days, microseconds))
        }
        IntervalExpr::Literal(value) => {
            let raw = from_ast_string(value)?;
            let IntervalLiteral {
                interval: _,
                value: parsed,
            } = parse_interval_literal(&raw)?;
            parse_calendar_interval(parsed, negated)
        }
    }
}

pub fn from_ast_signed_interval(value: Signed<IntervalExpr>) -> SqlResult<IntervalValue> {
    let negated = value.is_negative();
    let interval = value.into_inner();
    match interval {
        IntervalExpr::Standard {
            value,
            qualifier,
            tail,
        } => {
            if !tail.is_empty() {
                return Err(single_from_to_unit_error());
            }
            let (raw_str, value_negated) = extract_standard_interval_string(value, &qualifier)?;
            let kind = from_ast_interval_qualifier(&qualifier, &raw_str)?;
            from_ast_standard_interval_str(&raw_str, kind, negated ^ value_negated)
        }
        IntervalExpr::MultiUnit { head, tail } => {
            let (months, days, microseconds, year_month_fields, day_time_fields) =
                parse_multi_units_raw(head, tail)?;
            let has_year_month_fields = year_month_fields.0.is_some();
            let has_day_time_fields = day_time_fields.0.is_some();
            match (has_year_month_fields, has_day_time_fields) {
                (true, false) => {
                    let months = if negated {
                        months
                            .checked_neg()
                            .ok_or_else(|| arithmetic_exception("interval"))?
                    } else {
                        months
                    };
                    Ok(IntervalValue::YearMonth {
                        months,
                        start_field: year_month_fields
                            .0
                            .unwrap_or(spec::IntervalFieldType::Month),
                        end_field: year_month_fields.1,
                    })
                }
                (true, true) => {
                    let months = if negated {
                        months
                            .checked_neg()
                            .ok_or_else(|| arithmetic_exception("interval"))?
                    } else {
                        months
                    };
                    let days = if negated {
                        days.checked_neg()
                            .ok_or_else(|| arithmetic_exception("interval"))?
                    } else {
                        days
                    };
                    let microseconds = if negated {
                        microseconds
                            .checked_neg()
                            .ok_or_else(|| arithmetic_exception("interval"))?
                    } else {
                        microseconds
                    };
                    let nanoseconds = microseconds.checked_mul(1_000).ok_or_else(|| {
                        SqlError::invalid(
                            "[INTERVAL_ARITHMETIC_OVERFLOW] Interval arithmetic overflow.",
                        )
                    })?;
                    Ok(IntervalValue::MonthDayNanosecond {
                        months,
                        days,
                        nanoseconds,
                    })
                }
                (false, _) => {
                    let collapsed_i128 =
                        i128::from(days) * i128::from(MICROS_PER_DAY) + i128::from(microseconds);
                    let collapsed = i64::try_from(collapsed_i128)
                        .map_err(|_| arithmetic_exception("interval"))?;
                    let microseconds = if negated {
                        collapsed
                            .checked_neg()
                            .ok_or_else(|| arithmetic_exception("interval"))?
                    } else {
                        collapsed
                    };
                    Ok(IntervalValue::Microsecond {
                        microseconds,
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

fn expr_is_signed_string_literal(expr: &Expr) -> bool {
    match expr {
        Expr::UnaryOperator(UnaryOperator::Plus(_) | UnaryOperator::Minus(_), inner) => {
            expr_is_signed_string_literal(inner)
        }
        Expr::Atom(AtomExpr::StringLiteral(..)) => true,
        _ => false,
    }
}

fn extract_adjacent_string_expr(mut expr: Expr) -> Option<(String, bool)> {
    let mut neg = false;
    loop {
        match expr {
            Expr::UnaryOperator(UnaryOperator::Plus(_), inner) => {
                expr = *inner;
            }
            Expr::UnaryOperator(UnaryOperator::Minus(_), inner) => {
                neg = !neg;
                expr = *inner;
            }
            Expr::Atom(AtomExpr::StringLiteral(head, tail)) if !tail.is_empty() => {
                let mut out = from_ast_string(head).ok()?;
                for part in tail {
                    out.push_str(&from_ast_string(part).ok()?);
                }
                return Some((out, neg));
            }
            _ => return None,
        }
    }
}

fn extract_standard_interval_string(
    value: Expr,
    qualifier: &IntervalQualifier,
) -> SqlResult<(String, bool)> {
    if qualifier.1.is_some() && !expr_is_signed_string_literal(&value) {
        return Err(SqlError::invalid(
            "[_LEGACY_ERROR_TEMP_0027] The value of from-to unit must be a string.",
        ));
    }
    if let Some((concat, neg)) = extract_adjacent_string_expr(value.clone()) {
        return Ok((concat, neg));
    }
    let signed: Signed<String> = parse_signed_value(value)?;
    let neg = signed.is_negative();
    Ok((signed.into_inner(), neg))
}

fn parse_interval_year_month_string(
    s: &str,
    negated: bool,
    interval_regex: &Regex,
    start_field: spec::IntervalFieldType,
    end_field: Option<spec::IntervalFieldType>,
) -> SqlResult<IntervalValue> {
    let error = || SqlError::invalid(format!("interval: {s}"));
    let captures = interval_regex.captures(s).ok_or_else(error)?;
    let negated = negated ^ (captures.name("sign").map(|m| m.as_str()) == Some("-"));
    let years: i128 = extract_match(&captures, "year", error)?.unwrap_or(0);
    let months: i128 = extract_match(&captures, "month", error)?.unwrap_or(0);
    if start_field == spec::IntervalFieldType::Year && months > 11 {
        return Err(SqlError::invalid(format!(
            "[INVALID_INTERVAL_FORMAT.INTERVAL_PARSING] Error parsing '{s}' to interval. \
            requirement failed: month {months} outside range [0, 11]"
        )));
    }
    let total = years
        .checked_mul(12)
        .and_then(|y| y.checked_add(months))
        .ok_or_else(|| arithmetic_exception(s))?;
    let signed_total = if negated { -total } else { total };
    Ok(IntervalValue::YearMonth {
        months: i32::try_from(signed_total).map_err(|_| arithmetic_exception(s))?,
        start_field,
        end_field,
    })
}

fn parse_interval_day_time_string(
    s: &str,
    negated: bool,
    interval_regex: &Regex,
    start_field: spec::IntervalFieldType,
    end_field: Option<spec::IntervalFieldType>,
) -> SqlResult<IntervalValue> {
    let error = || SqlError::invalid(format!("interval: {s}"));
    let captures = interval_regex.captures(s).ok_or_else(error)?;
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
    let days: i128 = extract_match(&captures, "day", error)?.unwrap_or(0);
    let hours: i128 = extract_match(&captures, "hour", error)?.unwrap_or(0);
    let minutes: i128 = extract_match(&captures, "minute", error)?.unwrap_or(0);
    let seconds: i128 = extract_match(&captures, "second", error)?.unwrap_or(0);
    let microseconds: i128 = extract_fraction_match(&captures, "fraction", 6, error)?.unwrap_or(0);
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
        .ok_or_else(|| arithmetic_exception(s))?;
    let signed_total = if negated { -total } else { total };
    Ok(IntervalValue::Microsecond {
        microseconds: i64::try_from(signed_total).map_err(|_| arithmetic_exception(s))?,
        start_field,
        end_field,
    })
}

enum StandardIntervalKind {
    Year,
    YearToMonth,
    Month,
    Day,
    DayToHour,
    DayToMinute,
    DayToSecond,
    Hour,
    HourToMinute,
    HourToSecond,
    Minute,
    MinuteToSecond,
    Second,
}

/// Parses an interval string using the target type's qualifiers for bare values.
/// Explicit interval literals must have the same qualifiers as the target.
pub fn parse_interval_with_qualifier(
    value: &str,
    qualifier: spec::SparkIntervalMetadata,
) -> SqlResult<IntervalValue> {
    use spec::IntervalFieldType::{Day, Hour, Minute, Month, Second, Year};

    let start = qualifier.start_field();
    let end = qualifier.end_field();
    let regex = match (start, end) {
        (Year, Year) => &*INTERVAL_YEAR_REGEX,
        (Year, Month) => &*INTERVAL_YEAR_TO_MONTH_REGEX,
        (Month, Month) => &*INTERVAL_MONTH_REGEX,
        (Day, Day) => &*INTERVAL_DAY_REGEX,
        (Day, Hour) => &*INTERVAL_DAY_TO_HOUR_REGEX,
        (Day, Minute) => &*INTERVAL_DAY_TO_MINUTE_REGEX,
        (Day, Second) => &*INTERVAL_DAY_TO_SECOND_REGEX,
        (Hour, Hour) => &*INTERVAL_HOUR_REGEX,
        (Hour, Minute) => &*INTERVAL_HOUR_TO_MINUTE_REGEX,
        (Hour, Second) => &*INTERVAL_HOUR_TO_SECOND_REGEX,
        (Minute, Minute) => &*INTERVAL_MINUTE_REGEX,
        (Minute, Second) => &*INTERVAL_MINUTE_TO_SECOND_REGEX,
        (Second, Second) => &*INTERVAL_SECOND_REGEX,
        _ => return Err(SqlError::invalid("interval qualifier")),
    };
    let end_field = (start != end).then_some(end);
    if regex.is_match(value) {
        validate_interval_fraction(value)?;
        return match qualifier {
            spec::SparkIntervalMetadata::YearMonth { .. } => {
                parse_interval_year_month_string(value, false, regex, start, end_field)
            }
            spec::SparkIntervalMetadata::DayTime { .. } => {
                parse_interval_day_time_string(value, false, regex, start, end_field)
            }
        };
    }

    let literal = parse_interval_literal(value)?;
    if literal.interval.is_none() {
        return Err(SqlError::invalid(format!("interval: {value}")));
    }
    let literal_value = match &literal.value {
        IntervalExpr::Standard { value, tail, .. } if tail.is_empty() => value,
        IntervalExpr::MultiUnit { head, tail } if tail.is_empty() => &head.value,
        _ => return Err(SqlError::invalid(format!("interval: {value}"))),
    };
    let literal_value = match literal_value {
        Expr::UnaryOperator(UnaryOperator::Plus(_) | UnaryOperator::Minus(_), value) => {
            value.as_ref()
        }
        value => value,
    };
    match literal_value {
        Expr::Atom(AtomExpr::StringLiteral(head, tail)) if tail.is_empty() => {
            validate_interval_fraction(&from_ast_string(head.clone())?)?;
        }
        _ => return Err(SqlError::invalid(format!("interval: {value}"))),
    };
    let interval = from_ast_signed_interval(Signed::Positive(literal.value))?;
    match &interval {
        IntervalValue::YearMonth {
            start_field,
            end_field,
            ..
        }
        | IntervalValue::Microsecond {
            start_field,
            end_field,
            ..
        } if *start_field == start && end_field.unwrap_or(*start_field) == end => Ok(interval),
        _ => Err(SqlError::invalid(format!(
            "interval does not match target qualifier: {value}"
        ))),
    }
}

fn validate_interval_fraction(value: &str) -> SqlResult<()> {
    // Casts require 1–9 fractional digits, whereas SQL interval literals also
    // allow a trailing decimal point.
    if let Some((_, fraction)) = value.trim_end().split_once('.')
        && !(1..=9).contains(&fraction.len())
    {
        return Err(SqlError::invalid(format!("interval: {value}")));
    }
    Ok(())
}

fn from_ast_interval_qualifier(
    qualifier: &IntervalQualifier,
    raw_input: &str,
) -> SqlResult<StandardIntervalKind> {
    let from_name = interval_unit_name(&qualifier.0);
    match &qualifier.1 {
        None => match from_name {
            "year" => Ok(StandardIntervalKind::Year),
            "month" => Ok(StandardIntervalKind::Month),
            "day" => Ok(StandardIntervalKind::Day),
            "hour" => Ok(StandardIntervalKind::Hour),
            "minute" => Ok(StandardIntervalKind::Minute),
            "second" => Ok(StandardIntervalKind::Second),
            other => Err(SqlError::invalid(format!(
                "[INVALID_INTERVAL_FORMAT.INVALID_UNIT] Error parsing '{raw_input}' to interval. \
                Invalid unit '{other}'."
            ))),
        },
        Some((_, to_unit)) => {
            let to_name = interval_unit_name(to_unit);
            match (from_name, to_name) {
                ("year", "month") => Ok(StandardIntervalKind::YearToMonth),
                ("day", "hour") => Ok(StandardIntervalKind::DayToHour),
                ("day", "minute") => Ok(StandardIntervalKind::DayToMinute),
                ("day", "second") => Ok(StandardIntervalKind::DayToSecond),
                ("hour", "minute") => Ok(StandardIntervalKind::HourToMinute),
                ("hour", "second") => Ok(StandardIntervalKind::HourToSecond),
                ("minute", "second") => Ok(StandardIntervalKind::MinuteToSecond),
                _ => Err(SqlError::invalid(format!(
                    "[INVALID_INTERVAL_FORMAT.UNSUPPORTED_FROM_TO_EXPRESSION] Error parsing \
                    '{raw_input}' to interval. Please ensure that the value provided is in a \
                    valid format for defining an interval. You can reference the documentation \
                    for the correct format. Cannot support (interval '{raw_input}' {from_name} \
                    to {to_name}) expression."
                ))),
            }
        }
    }
}

fn from_ast_standard_interval_str(
    value: &str,
    kind: StandardIntervalKind,
    negated: bool,
) -> SqlResult<IntervalValue> {
    match kind {
        StandardIntervalKind::Year => parse_interval_year_month_string(
            value,
            negated,
            &INTERVAL_YEAR_REGEX,
            spec::IntervalFieldType::Year,
            None,
        ),
        StandardIntervalKind::YearToMonth => parse_interval_year_month_string(
            value,
            negated,
            &INTERVAL_YEAR_TO_MONTH_REGEX,
            spec::IntervalFieldType::Year,
            Some(spec::IntervalFieldType::Month),
        ),
        StandardIntervalKind::Month => parse_interval_year_month_string(
            value,
            negated,
            &INTERVAL_MONTH_REGEX,
            spec::IntervalFieldType::Month,
            None,
        ),
        StandardIntervalKind::Day => parse_interval_day_time_string(
            value,
            negated,
            &INTERVAL_DAY_REGEX,
            spec::IntervalFieldType::Day,
            None,
        ),
        StandardIntervalKind::DayToHour => parse_interval_day_time_string(
            value,
            negated,
            &INTERVAL_DAY_TO_HOUR_REGEX,
            spec::IntervalFieldType::Day,
            Some(spec::IntervalFieldType::Hour),
        ),
        StandardIntervalKind::DayToMinute => parse_interval_day_time_string(
            value,
            negated,
            &INTERVAL_DAY_TO_MINUTE_REGEX,
            spec::IntervalFieldType::Day,
            Some(spec::IntervalFieldType::Minute),
        ),
        StandardIntervalKind::DayToSecond => parse_interval_day_time_string(
            value,
            negated,
            &INTERVAL_DAY_TO_SECOND_REGEX,
            spec::IntervalFieldType::Day,
            Some(spec::IntervalFieldType::Second),
        ),
        StandardIntervalKind::Hour => parse_interval_day_time_string(
            value,
            negated,
            &INTERVAL_HOUR_REGEX,
            spec::IntervalFieldType::Hour,
            None,
        ),
        StandardIntervalKind::HourToMinute => parse_interval_day_time_string(
            value,
            negated,
            &INTERVAL_HOUR_TO_MINUTE_REGEX,
            spec::IntervalFieldType::Hour,
            Some(spec::IntervalFieldType::Minute),
        ),
        StandardIntervalKind::HourToSecond => parse_interval_day_time_string(
            value,
            negated,
            &INTERVAL_HOUR_TO_SECOND_REGEX,
            spec::IntervalFieldType::Hour,
            Some(spec::IntervalFieldType::Second),
        ),
        StandardIntervalKind::Minute => parse_interval_day_time_string(
            value,
            negated,
            &INTERVAL_MINUTE_REGEX,
            spec::IntervalFieldType::Minute,
            None,
        ),
        StandardIntervalKind::MinuteToSecond => parse_interval_day_time_string(
            value,
            negated,
            &INTERVAL_MINUTE_TO_SECOND_REGEX,
            spec::IntervalFieldType::Minute,
            Some(spec::IntervalFieldType::Second),
        ),
        StandardIntervalKind::Second => parse_interval_day_time_string(
            value,
            negated,
            &INTERVAL_SECOND_REGEX,
            spec::IntervalFieldType::Second,
            None,
        ),
    }
}

type IntervalFieldBounds = (
    Option<spec::IntervalFieldType>,
    Option<spec::IntervalFieldType>,
);

struct ParsedMultiUnitNumber {
    signed_whole: i64,
    signed_fraction_micros: i64,
    has_fraction: bool,
    raw_display: String,
}

fn extract_multi_unit_number_text(mut expr: Expr, unit_name: &str) -> SqlResult<(String, bool)> {
    let mut sign_flip = false;
    loop {
        match expr {
            Expr::UnaryOperator(UnaryOperator::Plus(_), inner) => {
                expr = *inner;
            }
            Expr::UnaryOperator(UnaryOperator::Minus(_), inner) => {
                sign_flip = !sign_flip;
                expr = *inner;
            }
            Expr::Atom(AtomExpr::NumberLiteral(NumberLiteral {
                span: _,
                value,
                suffix: None,
            })) => {
                return Ok((value, sign_flip));
            }
            Expr::Atom(AtomExpr::StringLiteral(head, tail)) => {
                let mut raw = from_ast_string(head)?;
                for part in tail {
                    raw.push_str(&from_ast_string(part)?);
                }
                if raw.chars().any(char::is_alphabetic) {
                    return Err(SqlError::invalid(format!(
                        "[_LEGACY_ERROR_TEMP_0026] Can only use numbers in the interval value \
                        part for multiple unit value pairs interval form, but got invalid value: \
                        {raw}."
                    )));
                }
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    return Err(SqlError::invalid(format!(
                        "[INVALID_INTERVAL_FORMAT.UNRECOGNIZED_NUMBER] Error parsing \
                        '{raw} {unit_name}' to interval. Unrecognized number '{unit_name}'."
                    )));
                }
                return Ok((trimmed.to_string(), sign_flip));
            }
            other => {
                return Err(SqlError::invalid(format!("literal expression: {other:?}")));
            }
        }
    }
}

fn parse_multi_unit_number(expr: Expr, unit_name: &str) -> SqlResult<ParsedMultiUnitNumber> {
    let (raw, sign_flip) = extract_multi_unit_number_text(expr, unit_name)?;
    let bytes = raw.as_bytes();
    let invalid_value = || {
        SqlError::invalid(format!(
            "[INVALID_INTERVAL_FORMAT.INVALID_VALUE] Error parsing '{raw} {unit_name}' to \
            interval. Invalid value '{raw}'."
        ))
    };
    let unrecognized_number = || {
        SqlError::invalid(format!(
            "[INVALID_INTERVAL_FORMAT.UNRECOGNIZED_NUMBER] Error parsing '{raw} {unit_name}' to \
            interval. Unrecognized number '{raw}'."
        ))
    };

    let Some(&first) = bytes.first() else {
        return Err(unrecognized_number());
    };
    let (is_neg, mut idx) = match first {
        b'-' => (!sign_flip, 1usize),
        b'+' => (sign_flip, 1usize),
        b'0'..=b'9' | b'.' => (sign_flip, 0usize),
        _ => return Err(unrecognized_number()),
    };
    while bytes.get(idx).is_some_and(u8::is_ascii_whitespace) {
        idx += 1;
    }
    let Some(&after_sign) = bytes.get(idx) else {
        return Err(invalid_value());
    };

    let mut whole = 0i64;
    let mut has_fraction = false;
    let mut frac_start = None;
    let point_prefixed = after_sign == b'.';

    if point_prefixed {
        has_fraction = true;
        frac_start = Some(idx + 1);
    } else {
        if !after_sign.is_ascii_digit() {
            return Err(invalid_value());
        }
        while let Some(&b) = bytes.get(idx) {
            if b.is_ascii_digit() {
                whole = whole
                    .checked_mul(10)
                    .and_then(|v| v.checked_add(i64::from(b - b'0')))
                    .ok_or_else(|| arithmetic_exception(&raw))?;
                idx += 1;
            } else if b == b'.' {
                has_fraction = true;
                frac_start = Some(idx + 1);
                break;
            } else {
                return Err(invalid_value());
            }
        }
    }

    let mut fraction_micros = 0i64;
    if let Some(fstart) = frac_start {
        let frac_bytes = bytes.get(fstart..).unwrap_or(&[]);
        if point_prefixed && frac_bytes.is_empty() {
            return Err(invalid_value());
        }
        let mut scale = 100_000i64;
        for (digit_idx, &b) in frac_bytes.iter().enumerate() {
            if !b.is_ascii_digit() {
                return Err(invalid_value());
            }
            if digit_idx >= 9 {
                return Err(SqlError::invalid(format!(
                    "[INVALID_INTERVAL_FORMAT.INVALID_PRECISION] Error parsing '{raw} {unit_name}' \
                    to interval. Interval can only support nanosecond precision, '{raw}' is out \
                    of range."
                )));
            }
            if scale > 0 {
                fraction_micros += i64::from(b - b'0') * scale;
                scale /= 10;
            }
        }
    }

    let signed_whole = if is_neg { -whole } else { whole };
    let signed_fraction_micros = if is_neg {
        -fraction_micros
    } else {
        fraction_micros
    };

    Ok(ParsedMultiUnitNumber {
        signed_whole,
        signed_fraction_micros,
        has_fraction,
        raw_display: raw,
    })
}

fn parse_multi_units_raw(
    head: IntervalValueWithUnit,
    tail: Vec<IntervalTailUnit>,
) -> SqlResult<(i32, i32, i64, IntervalFieldBounds, IntervalFieldBounds)> {
    if tail.iter().any(|item| item.to.is_some()) {
        return Err(single_from_to_unit_error());
    }
    let mut months = 0i32;
    let mut days = 0i32;
    let mut microseconds = 0i64;
    let mut year_month_fields = (None, None);
    let mut day_time_fields = (None, None);

    let items =
        std::iter::once((head.value, head.unit)).chain(tail.into_iter().map(|t| (t.value, t.unit)));

    for (value_expr, unit) in items {
        let unit_name = interval_unit_name(&unit);
        let parsed = parse_multi_unit_number(value_expr, unit_name)?;
        if parsed.has_fraction
            && !matches!(unit, IntervalUnit::Second(_) | IntervalUnit::Seconds(_))
        {
            return Err(SqlError::invalid(format!(
                "[INVALID_INTERVAL_FORMAT.INVALID_FRACTION] Error parsing '{} {unit_name}' to \
                interval. '{unit_name}' cannot have fractional part.",
                parsed.raw_display
            )));
        }
        if matches!(
            unit,
            IntervalUnit::Nanosecond(_) | IntervalUnit::Nanoseconds(_)
        ) {
            return Err(SqlError::invalid(format!(
                "[INVALID_INTERVAL_FORMAT.INVALID_UNIT] Error parsing '{} {unit_name}' to \
                interval. Invalid unit '{unit_name}'.",
                parsed.raw_display
            )));
        }

        let err = || arithmetic_exception(&parsed.raw_display);
        match unit {
            IntervalUnit::Year(_) | IntervalUnit::Years(_) => {
                extend_interval_fields(&mut year_month_fields, spec::IntervalFieldType::Year);
                let delta = parsed
                    .signed_whole
                    .checked_mul(12)
                    .and_then(|v| i32::try_from(v).ok())
                    .ok_or_else(err)?;
                months = months.checked_add(delta).ok_or_else(err)?;
            }
            IntervalUnit::Month(_) | IntervalUnit::Months(_) => {
                extend_interval_fields(&mut year_month_fields, spec::IntervalFieldType::Month);
                let delta = i32::try_from(parsed.signed_whole).map_err(|_| err())?;
                months = months.checked_add(delta).ok_or_else(err)?;
            }
            IntervalUnit::Week(_) | IntervalUnit::Weeks(_) => {
                extend_interval_fields(&mut day_time_fields, spec::IntervalFieldType::Day);
                let delta = parsed
                    .signed_whole
                    .checked_mul(7)
                    .and_then(|v| i32::try_from(v).ok())
                    .ok_or_else(err)?;
                days = days.checked_add(delta).ok_or_else(err)?;
            }
            IntervalUnit::Day(_) | IntervalUnit::Days(_) => {
                extend_interval_fields(&mut day_time_fields, spec::IntervalFieldType::Day);
                let delta = i32::try_from(parsed.signed_whole).map_err(|_| err())?;
                days = days.checked_add(delta).ok_or_else(err)?;
            }
            IntervalUnit::Hour(_) | IntervalUnit::Hours(_) => {
                extend_interval_fields(&mut day_time_fields, spec::IntervalFieldType::Hour);
                let delta = parsed
                    .signed_whole
                    .checked_mul(MICROS_PER_HOUR)
                    .ok_or_else(err)?;
                microseconds = microseconds.checked_add(delta).ok_or_else(err)?;
            }
            IntervalUnit::Minute(_) | IntervalUnit::Minutes(_) => {
                extend_interval_fields(&mut day_time_fields, spec::IntervalFieldType::Minute);
                let delta = parsed
                    .signed_whole
                    .checked_mul(MICROS_PER_MINUTE)
                    .ok_or_else(err)?;
                microseconds = microseconds.checked_add(delta).ok_or_else(err)?;
            }
            IntervalUnit::Second(_) | IntervalUnit::Seconds(_) => {
                extend_interval_fields(&mut day_time_fields, spec::IntervalFieldType::Second);
                let delta = parsed
                    .signed_whole
                    .checked_mul(MICROS_PER_SECOND)
                    .and_then(|v| v.checked_add(parsed.signed_fraction_micros))
                    .ok_or_else(err)?;
                microseconds = microseconds.checked_add(delta).ok_or_else(err)?;
            }
            IntervalUnit::Millisecond(_) | IntervalUnit::Milliseconds(_) => {
                extend_interval_fields(&mut day_time_fields, spec::IntervalFieldType::Second);
                let delta = parsed
                    .signed_whole
                    .checked_mul(MICROS_PER_MILLISECOND)
                    .ok_or_else(err)?;
                microseconds = microseconds.checked_add(delta).ok_or_else(err)?;
            }
            IntervalUnit::Microsecond(_) | IntervalUnit::Microseconds(_) => {
                extend_interval_fields(&mut day_time_fields, spec::IntervalFieldType::Second);
                microseconds = microseconds
                    .checked_add(parsed.signed_whole)
                    .ok_or_else(err)?;
            }
            IntervalUnit::Nanosecond(_) | IntervalUnit::Nanoseconds(_) => {
                return Err(SqlError::invalid(format!(
                    "[INVALID_INTERVAL_FORMAT.INVALID_UNIT] Invalid unit '{unit_name}'."
                )));
            }
        }
    }

    Ok((
        months,
        days,
        microseconds,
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
