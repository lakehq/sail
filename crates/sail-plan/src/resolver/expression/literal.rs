// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use datafusion_expr::expr::{self, FieldMetadata};
use sail_common::datetime::calendar::{
    MICROS_PER_DAY, civil_from_days_wide, days_from_civil, days_in_month,
};
use sail_common::datetime::parse::{
    ParsedTimestamp, TimeParseError, extract_trailing_tz, parse_date_string,
    parse_time_string_with_precision, parse_timestamp_string_nanos,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::spec;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::formatter::{
    SparkDayTimeIntervalFormatter, SparkYearMonthIntervalFormatter,
};
use sail_common_datafusion::session::plan::PlanService;

use crate::config::DefaultTimestampType;
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::state::PlanResolverState;

pub(crate) const SAIL_TIME_PRECISION_METADATA_KEY: &str = "sail:time_precision";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SpecialLiteralKind {
    Epoch,
    Now,
    Today,
    Tomorrow,
    Yesterday,
}

fn parse_special_literal_kind(value: &str) -> Option<SpecialLiteralKind> {
    let (word, trailing_tz) = extract_trailing_tz(value)?;
    let kind = if word.eq_ignore_ascii_case("epoch") {
        SpecialLiteralKind::Epoch
    } else if word.eq_ignore_ascii_case("now") {
        if !trailing_tz.is_empty() {
            return None;
        }
        SpecialLiteralKind::Now
    } else if word.eq_ignore_ascii_case("today") {
        SpecialLiteralKind::Today
    } else if word.eq_ignore_ascii_case("tomorrow") {
        SpecialLiteralKind::Tomorrow
    } else if word.eq_ignore_ascii_case("yesterday") {
        SpecialLiteralKind::Yesterday
    } else {
        return None;
    };
    if !trailing_tz.is_empty() && SparkTimeZone::parse(trailing_tz).is_err() {
        return None;
    }
    Some(kind)
}

fn resolve_special_date(
    value: &str,
    zone: &SparkTimeZone,
    now_utc_micros: i64,
) -> Option<PlanResult<i32>> {
    let kind = parse_special_literal_kind(value)?;
    let overflow = || {
        PlanError::invalid(format!(
            "[DATETIME_OVERFLOW] Date literal '{value}' overflows DATE."
        ))
    };
    let days = match kind {
        SpecialLiteralKind::Epoch => 0,
        SpecialLiteralKind::Now | SpecialLiteralKind::Today => {
            let Some(d) = zone.current_date_days(now_utc_micros) else {
                return Some(Err(overflow()));
            };
            d
        }
        SpecialLiteralKind::Tomorrow => {
            let Some(d) = zone
                .current_date_days(now_utc_micros)
                .and_then(|d| d.checked_add(1))
            else {
                return Some(Err(overflow()));
            };
            d
        }
        SpecialLiteralKind::Yesterday => {
            let Some(d) = zone
                .current_date_days(now_utc_micros)
                .and_then(|d| d.checked_sub(1))
            else {
                return Some(Err(overflow()));
            };
            d
        }
    };
    Some(Ok(days))
}

fn resolve_special_timestamp_micros(
    value: &str,
    zone: &SparkTimeZone,
    now_utc_micros: i64,
    is_ltz: bool,
) -> Option<PlanResult<i64>> {
    let kind = parse_special_literal_kind(value)?;
    let overflow = || {
        PlanError::invalid(format!(
            "[DATETIME_OVERFLOW] Timestamp literal '{value}' overflows TIMESTAMP."
        ))
    };
    if kind == SpecialLiteralKind::Epoch {
        return Some(Ok(0));
    }
    if kind == SpecialLiteralKind::Now {
        if is_ltz {
            return Some(Ok(now_utc_micros));
        }
        return Some(
            zone.utc_to_local_micros(now_utc_micros)
                .ok_or_else(overflow),
        );
    }
    let Some(base_days) = zone.current_date_days(now_utc_micros) else {
        return Some(Err(overflow()));
    };
    let target_days = match kind {
        SpecialLiteralKind::Today => Some(base_days),
        SpecialLiteralKind::Tomorrow => base_days.checked_add(1),
        SpecialLiteralKind::Yesterday => base_days.checked_sub(1),
        SpecialLiteralKind::Epoch | SpecialLiteralKind::Now => Some(base_days),
    };
    let Some(target_days) = target_days else {
        return Some(Err(overflow()));
    };
    if is_ltz {
        Some(zone.days_to_utc_micros(target_days).ok_or_else(overflow))
    } else {
        Some(
            i64::try_from(i128::from(target_days) * i128::from(MICROS_PER_DAY))
                .map_err(|_| overflow()),
        )
    }
}

fn parsed_timestamp_to_micros(
    value: &str,
    literal_type: &'static str,
    parsed: &ParsedTimestamp<'_>,
    is_ltz: bool,
    session_tz: &SparkTimeZone,
    now_utc_micros: i64,
) -> PlanResult<i64> {
    let cannot_parse = || {
        PlanError::invalid(format!(
            "[INVALID_TYPED_LITERAL] The value of the typed literal \"{literal_type}\" is invalid: '{value}'."
        ))
    };
    // Validate any embedded timezone suffix even when `TIMESTAMP_NTZ` ignores the offset.
    let parsed_tz = match parsed.timezone.as_deref() {
        Some(tz_str) => Some(SparkTimeZone::parse_embedded(tz_str).map_err(|_| cannot_parse())?),
        None => None,
    };

    let [
        raw_year,
        raw_month,
        raw_day,
        hour,
        minute,
        second,
        micros,
        ..,
    ] = parsed.segments;
    let (year, month, day) = if parsed.just_time {
        if !is_ltz {
            return Err(cannot_parse());
        }
        let eff_tz = parsed_tz.as_ref().unwrap_or(session_tz);
        let days = eff_tz.current_date_days(now_utc_micros).ok_or_else(|| {
            PlanError::invalid(format!(
                "[DATETIME_OVERFLOW] Current date out of range for '{value}'."
            ))
        })?;
        civil_from_days_wide(i64::from(days)).ok_or_else(|| {
            PlanError::invalid(format!(
                "[DATETIME_OVERFLOW] Current date out of range for '{value}'."
            ))
        })?
    } else {
        let m = u8::try_from(raw_month).map_err(|_| cannot_parse())?;
        let d = u8::try_from(raw_day).map_err(|_| cannot_parse())?;
        (raw_year, m, d)
    };

    let max_day = days_in_month(year, month).ok_or_else(cannot_parse)?;
    if day == 0
        || day > max_day
        || !(0..24).contains(&hour)
        || !(0..60).contains(&minute)
        || !(0..60).contains(&second)
        || !(0..1_000_000).contains(&micros)
    {
        return Err(cannot_parse());
    }
    let epoch_days = days_from_civil(year, month, day).ok_or_else(cannot_parse)?;
    let local_micros_i128 = i128::from(epoch_days) * i128::from(MICROS_PER_DAY)
        + i128::from(hour) * 3_600_000_000
        + i128::from(minute) * 60_000_000
        + i128::from(second) * 1_000_000
        + i128::from(micros);

    if is_ltz {
        let eff_tz = parsed_tz.as_ref().unwrap_or(session_tz);
        eff_tz
            .local_to_utc_micros_i128(local_micros_i128)
            .ok_or_else(|| {
                PlanError::invalid(format!(
                    "[DATETIME_OVERFLOW] Timestamp literal '{value}' overflows TIMESTAMP_LTZ."
                ))
            })
    } else {
        i64::try_from(local_micros_i128).map_err(|_| {
            PlanError::invalid(format!(
                "[DATETIME_OVERFLOW] Timestamp literal '{value}' overflows TIMESTAMP_NTZ."
            ))
        })
    }
}

fn system_now_utc_micros() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_micros()).unwrap_or(i64::MAX),
        Err(e) => {
            let neg = i128::try_from(e.duration().as_micros()).unwrap_or(0);
            i64::try_from(-neg).unwrap_or(i64::MIN)
        }
    }
}

impl PlanResolver<'_> {
    fn query_now_utc_micros(&self) -> i64 {
        self.ctx
            .state()
            .execution_props()
            .query_execution_start_time
            .map(|dt| dt.timestamp_micros())
            .unwrap_or_else(system_now_utc_micros)
    }

    pub(super) fn resolve_expression_literal(
        &self,
        literal: spec::Literal,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let interval_metadata = literal.spark_interval_metadata()?;
        let field_metadata = interval_metadata
            .map(|metadata| {
                let metadata = metadata.to_json()?;
                Ok::<_, crate::error::PlanError>(FieldMetadata::from(HashMap::from([(
                    spec::SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                    metadata,
                )])))
            })
            .transpose()?;
        let literal = self.resolve_literal(literal, state)?;
        let name = match (&literal, interval_metadata) {
            (
                datafusion_common::ScalarValue::IntervalYearMonth(Some(months)),
                Some(spec::SparkIntervalMetadata::YearMonth {
                    start_field,
                    end_field,
                }),
            ) => SparkYearMonthIntervalFormatter(*months, start_field, end_field).to_string(),
            (
                datafusion_common::ScalarValue::DurationMicrosecond(Some(micros)),
                Some(spec::SparkIntervalMetadata::DayTime {
                    start_field,
                    end_field,
                }),
            ) => SparkDayTimeIntervalFormatter(*micros, start_field, end_field).to_string(),
            _ => {
                let service = self.ctx.extension::<PlanService>()?;
                service
                    .plan_formatter()
                    .literal_to_string(&literal, &self.config.session_timezone)?
            }
        };
        Ok(NamedExpr::new(
            vec![name],
            expr::Expr::Literal(literal, field_metadata),
        ))
    }

    pub(super) fn resolve_expression_date(
        &self,
        value: String,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let now_utc_micros = self.query_now_utc_micros();
        let days = match resolve_special_date(&value, &self.config.spark_timezone, now_utc_micros) {
            Some(result) => result?,
            None => parse_date_string(&value).ok_or_else(|| {
                PlanError::invalid(format!(
                    "[INVALID_TYPED_LITERAL] The value of the typed literal \"DATE\" is invalid: \
                    '{value}'."
                ))
            })?,
        };
        let literal = spec::Literal::Date32 { days: Some(days) };
        self.resolve_expression_literal(literal, state)
    }

    pub(super) fn resolve_expression_timestamp(
        &self,
        value: String,
        timestamp_type: spec::TimestampType,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let now_utc_micros = self.query_now_utc_micros();
        let session_tz = &self.config.spark_timezone;
        let literal_type = match timestamp_type {
            spec::TimestampType::WithoutTimeZone => "TIMESTAMP_NTZ",
            spec::TimestampType::WithLocalTimeZone => "TIMESTAMP_LTZ",
            spec::TimestampType::Configured => "TIMESTAMP",
        };
        let cannot_parse = || {
            PlanError::invalid(format!(
                "[INVALID_TYPED_LITERAL] The value of the typed literal \"{literal_type}\" is invalid: '{value}'."
            ))
        };

        let (microseconds, resolved_type) =
            match (timestamp_type, self.config.default_timestamp_type) {
                (spec::TimestampType::WithoutTimeZone, _) => {
                    if let Some(special) =
                        resolve_special_timestamp_micros(&value, session_tz, now_utc_micros, false)
                    {
                        (special?, spec::TimestampType::WithoutTimeZone)
                    } else {
                        let (parsed, _) =
                            parse_timestamp_string_nanos(&value).ok_or_else(cannot_parse)?;
                        let micros = parsed_timestamp_to_micros(
                            &value,
                            literal_type,
                            &parsed,
                            false,
                            session_tz,
                            now_utc_micros,
                        )?;
                        (micros, spec::TimestampType::WithoutTimeZone)
                    }
                }
                (spec::TimestampType::WithLocalTimeZone, _)
                | (spec::TimestampType::Configured, DefaultTimestampType::TimestampLtz) => {
                    if let Some(special) =
                        resolve_special_timestamp_micros(&value, session_tz, now_utc_micros, true)
                    {
                        (special?, spec::TimestampType::WithLocalTimeZone)
                    } else {
                        let (parsed, _) =
                            parse_timestamp_string_nanos(&value).ok_or_else(cannot_parse)?;
                        let micros = parsed_timestamp_to_micros(
                            &value,
                            literal_type,
                            &parsed,
                            true,
                            session_tz,
                            now_utc_micros,
                        )?;
                        (micros, spec::TimestampType::WithLocalTimeZone)
                    }
                }
                (spec::TimestampType::Configured, DefaultTimestampType::TimestampNtz) => {
                    // Per `AstBuilder.scala:4585-4597`, evaluate `SpecialDatetimeValues` BEFORE
                    // checking `parsed.timezone.is_some()` so `TIMESTAMP 'tomorrow CET'` /
                    // `TIMESTAMP 'today'` produces `TIMESTAMP_NTZ` in `spark_timezone`.
                    if let Some(special) =
                        resolve_special_timestamp_micros(&value, session_tz, now_utc_micros, false)
                    {
                        (special?, spec::TimestampType::WithoutTimeZone)
                    } else {
                        let (parsed, _) =
                            parse_timestamp_string_nanos(&value).ok_or_else(cannot_parse)?;
                        let (is_ltz, out_type) = if parsed.timezone.is_some() {
                            (true, spec::TimestampType::WithLocalTimeZone)
                        } else {
                            (false, spec::TimestampType::WithoutTimeZone)
                        };
                        let micros = parsed_timestamp_to_micros(
                            &value,
                            literal_type,
                            &parsed,
                            is_ltz,
                            session_tz,
                            now_utc_micros,
                        )?;
                        (micros, out_type)
                    }
                }
            };

        let literal = spec::Literal::TimestampMicrosecond {
            microseconds: Some(microseconds),
            timestamp_type: resolved_type,
        };
        self.resolve_expression_literal(literal, state)
    }

    pub(super) fn resolve_expression_time(
        &self,
        value: String,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let (nanoseconds, frac_digits) =
            parse_time_string_with_precision(&value).map_err(|err| match err {
                TimeParseError::InvalidPrecision(_) => PlanError::invalid(format!(
                    "[INVALID_TIME_LITERAL_PRECISION] The time literal '{value}' has more than 9 \
                    fractional-second digits. The maximum supported fractional-second precision \
                    of a time literal is 9 (nanoseconds)."
                )),
                TimeParseError::InvalidSyntax => PlanError::invalid(format!(
                    "[INVALID_TYPED_LITERAL] The value of the typed literal \"TIME\" is invalid: \
                    '{value}'."
                )),
            })?;

        let literal = if frac_digits > 6 {
            spec::Literal::Time64Nanosecond {
                nanoseconds: Some(nanoseconds),
            }
        } else {
            spec::Literal::Time64Microsecond {
                microseconds: Some(nanoseconds / 1_000),
            }
        };
        let mut named = self.resolve_expression_literal(literal, state)?;
        if matches!(frac_digits, 7 | 8) {
            let precision = frac_digits.to_string();
            if let expr::Expr::Literal(scalar, _) = named.expr {
                let field_metadata = FieldMetadata::from(HashMap::from([(
                    SAIL_TIME_PRECISION_METADATA_KEY.to_string(),
                    precision.clone(),
                )]));
                named.expr = expr::Expr::Literal(scalar, Some(field_metadata));
            }
            named = named.with_metadata(vec![(
                SAIL_TIME_PRECISION_METADATA_KEY.to_string(),
                precision,
            )]);
        }
        Ok(named)
    }
}
