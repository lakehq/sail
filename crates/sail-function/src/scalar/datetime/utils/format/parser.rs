// SPDX-License-Identifier: Apache-2.0

use datafusion_common::{Result, exec_err};

use super::pattern::{
    DateTimeField, DateTimeFieldSpec, DateTimeFormat, DateTimeItem, FieldStyle, FractionSpec,
    PatternUse, SignStyle, ZoneField, ZoneSpec, ZoneStyle,
};

pub(crate) fn parse_datetime_pattern(
    pattern: &str,
    pattern_use: PatternUse,
) -> Result<DateTimeFormat> {
    let chars: Vec<char> = pattern.chars().collect();
    let has_era = pattern_has_unquoted_era(&chars);
    let mut position = 0;
    let items = parse_items(&chars, &mut position, false, pattern_use, has_era)?;
    if position != chars.len() {
        return exec_err!(
            "[INVALID_DATETIME_PATTERN] invalid datetime pattern: unexpected closing optional section"
        );
    }
    Ok(DateTimeFormat { items })
}

/// Returns `true` iff `chars` contains at least one unquoted `'G'` era designator, matching
/// Spark's `DateTimeFormatterHelper.convertIncompatiblePattern` (`'y'` maps to proleptic `'u'`
/// whenever no unquoted `'G'` is present).
fn pattern_has_unquoted_era(chars: &[char]) -> bool {
    let mut i = 0;
    while let Some(&ch) = chars.get(i) {
        if ch == '\'' {
            i += 1;
            if chars.get(i) == Some(&'\'') {
                i += 1;
                continue;
            }
            while let Some(&q) = chars.get(i) {
                if q == '\'' {
                    if chars.get(i + 1) == Some(&'\'') {
                        i += 2;
                    } else {
                        i += 1;
                        break;
                    }
                } else {
                    i += 1;
                }
            }
        } else {
            if ch == 'G' {
                return true;
            }
            i += 1;
        }
    }
    false
}

fn parse_items(
    chars: &[char],
    position: &mut usize,
    optional: bool,
    pattern_use: PatternUse,
    has_era: bool,
) -> Result<Vec<DateTimeItem>> {
    let mut items = Vec::new();
    let mut literal = String::new();

    while let Some(&ch) = chars.get(*position) {
        match ch {
            '\'' => {
                flush_literal(&mut items, &mut literal);
                literal.push_str(&parse_quoted_literal(chars, position)?);
            }
            '[' => {
                flush_literal(&mut items, &mut literal);
                *position += 1;
                items.push(DateTimeItem::Optional(parse_items(
                    chars,
                    position,
                    true,
                    pattern_use,
                    has_era,
                )?));
            }
            ']' => {
                if optional {
                    *position += 1;
                    flush_literal(&mut items, &mut literal);
                    return Ok(items);
                }
                return exec_err!(
                    "[INVALID_DATETIME_PATTERN] invalid datetime pattern: unexpected ']'"
                );
            }
            '#' | '{' | '}' => {
                return exec_err!(
                    "[INVALID_DATETIME_PATTERN.ILLEGAL_CHARACTER] invalid datetime pattern: reserved character '{ch}'"
                );
            }
            ch if ch.is_ascii_alphabetic() => {
                let symbol = ch;
                let token_start = *position;
                *position += 1;
                while chars.get(*position) == Some(&symbol) {
                    *position += 1;
                }
                let count = *position - token_start;

                flush_literal(&mut items, &mut literal);
                items.push(parse_field_item(symbol, count, pattern_use, has_era)?);
            }
            _ => {
                literal.push(ch);
                *position += 1;
            }
        }
    }

    if optional {
        return exec_err!(
            "[INVALID_DATETIME_PATTERN] invalid datetime pattern: unclosed optional section"
        );
    }
    flush_literal(&mut items, &mut literal);
    Ok(items)
}

fn parse_quoted_literal(chars: &[char], position: &mut usize) -> Result<String> {
    *position += 1;
    if chars.get(*position) == Some(&'\'') {
        *position += 1;
        return Ok("'".to_string());
    }

    let mut literal = String::new();
    while let Some(&ch) = chars.get(*position) {
        match ch {
            '\'' if chars.get(*position + 1) == Some(&'\'') => {
                literal.push('\'');
                *position += 2;
            }
            '\'' => {
                *position += 1;
                return Ok(literal);
            }
            other => {
                literal.push(other);
                *position += 1;
            }
        }
    }

    exec_err!("[INVALID_DATETIME_PATTERN] invalid datetime pattern: unclosed quoted literal")
}

fn flush_literal(items: &mut Vec<DateTimeItem>, literal: &mut String) {
    if !literal.is_empty() {
        items.push(DateTimeItem::Literal(std::mem::take(literal)));
    }
}

#[inline]
fn field_item(
    kind: DateTimeField,
    width: usize,
    style: FieldStyle,
    sign_style: SignStyle,
) -> Result<DateTimeItem> {
    Ok(DateTimeItem::Field(DateTimeFieldSpec {
        kind,
        width,
        style,
        sign_style,
    }))
}

fn parse_field_item(
    symbol: char,
    count: usize,
    pattern_use: PatternUse,
    has_era: bool,
) -> Result<DateTimeItem> {
    if matches!(symbol, 'Y' | 'W' | 'w' | 'u' | 'e' | 'c') {
        return exec_err!(
            "[INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_WEEK_BASED_PATTERN] invalid datetime pattern: week-based pattern letter '{symbol}'"
        );
    }
    if pattern_use == PatternUse::Parsing && matches!(symbol, 'E' | 'F' | 'q' | 'Q') {
        return exec_err!(
            "[INVALID_DATETIME_PATTERN.ILLEGAL_CHARACTER] Unrecognized datetime pattern: pattern letter '{symbol}' is unsupported for parsing"
        );
    }

    match symbol {
        'G' => {
            if count > 4 {
                return exec_err!(
                    "[INVALID_DATETIME_PATTERN.LENGTH] invalid datetime pattern: text field width must be 1 through 4"
                );
            }
            let style = if count == 4 {
                FieldStyle::TextFull
            } else {
                FieldStyle::TextShort
            };
            field_item(DateTimeField::Era, count, style, SignStyle::Normal)
        }
        'y' => {
            if count > 6 {
                return exec_err!(
                    "[INVALID_DATETIME_PATTERN.LENGTH] invalid datetime pattern: 'y' width must be 1 through 6"
                );
            }
            let kind = if has_era {
                DateTimeField::YearOfEra
            } else {
                DateTimeField::ProlepticYear
            };
            let sign_style = if count == 2 {
                SignStyle::Never
            } else if count >= 4 {
                SignStyle::ExceedsPad
            } else if has_era {
                SignStyle::NotNegative
            } else {
                SignStyle::Normal
            };
            field_item(kind, count, FieldStyle::Numeric, sign_style)
        }
        'Q' | 'q' | 'M' | 'L' => {
            if count > 4 {
                return exec_err!(
                    "[INVALID_DATETIME_PATTERN.LENGTH] invalid datetime pattern: text field width must be 1 through 4"
                );
            }
            let kind = if matches!(symbol, 'Q' | 'q') {
                DateTimeField::QuarterOfYear
            } else {
                DateTimeField::MonthOfYear
            };
            let style = match count {
                1 | 2 => FieldStyle::Numeric,
                3 => FieldStyle::TextShort,
                _ => FieldStyle::TextFull,
            };
            field_item(kind, count, style, SignStyle::NotNegative)
        }
        'E' => {
            if count > 4 {
                return exec_err!(
                    "[INVALID_DATETIME_PATTERN.LENGTH] invalid datetime pattern: text field width must be 1 through 4"
                );
            }
            let style = if count == 4 {
                FieldStyle::TextFull
            } else {
                FieldStyle::TextShort
            };
            field_item(DateTimeField::DayOfWeek, count, style, SignStyle::Normal)
        }
        'F' | 'a' => {
            if count != 1 {
                return exec_err!(
                    "[INVALID_DATETIME_PATTERN] invalid datetime pattern: '{symbol}' requires width 1"
                );
            }
            if symbol == 'F' {
                field_item(
                    DateTimeField::AlignedWeekOfMonth,
                    1,
                    FieldStyle::Numeric,
                    SignStyle::NotNegative,
                )
            } else {
                field_item(
                    DateTimeField::AmPmOfDay,
                    1,
                    FieldStyle::TextShort,
                    SignStyle::Normal,
                )
            }
        }
        'D' => {
            if count > 3 {
                return exec_err!(
                    "[INVALID_DATETIME_PATTERN] invalid datetime pattern: 'D' width must be 1 through 3"
                );
            }
            field_item(
                DateTimeField::DayOfYear,
                count,
                FieldStyle::Numeric,
                SignStyle::NotNegative,
            )
        }
        'd' | 'H' | 'h' | 'k' | 'K' | 'm' | 's' => {
            if count > 2 {
                return exec_err!(
                    "[INVALID_DATETIME_PATTERN] invalid datetime pattern: '{symbol}' width must be 1 or 2"
                );
            }
            let kind = match symbol {
                'd' => DateTimeField::DayOfMonth,
                'H' => DateTimeField::HourOfDay,
                'k' => DateTimeField::ClockHourOfDay,
                'K' => DateTimeField::HourOfAmPm,
                'h' => DateTimeField::ClockHourOfAmPm,
                'm' => DateTimeField::MinuteOfHour,
                _ => DateTimeField::SecondOfMinute,
            };
            field_item(kind, count, FieldStyle::Numeric, SignStyle::NotNegative)
        }
        'S' => {
            if count > 9 {
                return exec_err!(
                    "[INVALID_DATETIME_PATTERN] invalid datetime pattern: 'S' width must be 1 through 9"
                );
            }
            Ok(DateTimeItem::Fraction(FractionSpec {
                min_width: if pattern_use == PatternUse::Parsing {
                    1
                } else {
                    count
                },
                max_width: count,
            }))
        }
        'X' | 'x' => {
            if count > 5 {
                return exec_err!(
                    "[INVALID_DATETIME_PATTERN] invalid datetime pattern: offset width must be 1 through 5"
                );
            }
            Ok(DateTimeItem::Zone(ZoneSpec {
                kind: ZoneField::IsoOffset,
                width: count,
                zero_as_z: symbol == 'X',
                style: if count <= 2 {
                    ZoneStyle::Short
                } else {
                    ZoneStyle::Full
                },
            }))
        }
        'Z' => {
            if count > 5 {
                return exec_err!(
                    "[INVALID_DATETIME_PATTERN] invalid datetime pattern: offset width must be 1 through 5"
                );
            }
            Ok(DateTimeItem::Zone(ZoneSpec {
                kind: if count == 4 {
                    ZoneField::LocalizedOffset
                } else if count == 5 {
                    ZoneField::IsoOffset
                } else {
                    ZoneField::Rfc822Offset
                },
                width: count,
                zero_as_z: count == 5,
                style: if count <= 3 {
                    ZoneStyle::Short
                } else {
                    ZoneStyle::Full
                },
            }))
        }
        'O' => {
            if count != 1 && count != 4 {
                return exec_err!(
                    "[INVALID_DATETIME_PATTERN] invalid datetime pattern: 'O' requires width 1 or 4"
                );
            }
            Ok(DateTimeItem::Zone(ZoneSpec {
                kind: ZoneField::LocalizedOffset,
                width: count,
                zero_as_z: false,
                style: if count == 1 {
                    ZoneStyle::Short
                } else {
                    ZoneStyle::Full
                },
            }))
        }
        'V' => {
            if count != 2 {
                return exec_err!(
                    "[INVALID_DATETIME_PATTERN] invalid datetime pattern: 'V' requires width 2"
                );
            }
            Ok(DateTimeItem::Zone(ZoneSpec {
                kind: ZoneField::ZoneId,
                width: 2,
                zero_as_z: false,
                style: ZoneStyle::Id,
            }))
        }
        'z' => {
            if count > 4 {
                return exec_err!(
                    "[INVALID_DATETIME_PATTERN] invalid datetime pattern: 'z' width must be 1 through 4"
                );
            }
            Ok(DateTimeItem::Zone(ZoneSpec {
                kind: ZoneField::ZoneName,
                width: count,
                zero_as_z: false,
                style: if count <= 3 {
                    ZoneStyle::Short
                } else {
                    ZoneStyle::Full
                },
            }))
        }
        _ => exec_err!(
            "[INVALID_DATETIME_PATTERN.ILLEGAL_CHARACTER] invalid datetime pattern: unsupported pattern letter '{symbol}'"
        ),
    }
}
