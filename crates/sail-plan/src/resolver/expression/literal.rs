// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::ops::Mul;
use std::sync::Arc;

use arrow::datatypes::{DataType, TimeUnit};
use datafusion_expr::expr::{self, FieldMetadata};
use datafusion_expr::{ScalarUDF, cast, lit};
use sail_common::datetime::calendar::MICROS_PER_DAY;
use sail_common::datetime::parse::{
    SpecialDatetimeKind, TimeParseError, TimestampParseError, TimestampParseOptions,
    parse_date_string, parse_iso_timestamp_ticks, parse_special_datetime,
    parse_time_string_with_precision, parse_timestamp_string,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::spec;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::formatter::{
    SparkDayTimeIntervalFormatter, SparkYearMonthIntervalFormatter,
};
use sail_common_datafusion::metadata::SAIL_TIME_PRECISION_METADATA_KEY;
use sail_common_datafusion::session::plan::PlanService;
use sail_function::scalar::datetime::date_arithmetic::DateArithmetic;
use sail_function::scalar::datetime::epoch_time::{CurrentDate, LocalTimestamp};
use sail_function::scalar::datetime::timestamp::Timestamp;
use sail_function::scalar::datetime::timestamp_now::TimestampNow;

use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(super) fn resolve_expression_literal(
        &self,
        literal: spec::Literal,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let interval_metadata = literal.spark_interval_metadata()?;
        let field_metadata = interval_metadata
            .map(|metadata| {
                let metadata = metadata.to_json()?;
                Ok::<_, PlanError>(FieldMetadata::from(HashMap::from([(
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
        if let Some(kind) = parse_special_datetime(&value) {
            let tz = Arc::clone(&self.config.session_timezone);
            return match kind {
                SpecialDatetimeKind::Epoch => {
                    self.resolve_expression_literal(spec::Literal::Date32 { days: Some(0) }, state)
                }
                SpecialDatetimeKind::Now | SpecialDatetimeKind::Today => Ok(NamedExpr::new(
                    vec![format!("DATE '{value}'")],
                    ScalarUDF::from(CurrentDate::new(tz)).call(vec![]),
                )),
                SpecialDatetimeKind::Tomorrow => Ok(NamedExpr::new(
                    vec![format!("DATE '{value}'")],
                    ScalarUDF::from(DateArithmetic::date_add_days(true)).call(vec![
                        ScalarUDF::from(CurrentDate::new(tz)).call(vec![]),
                        lit(1_i32),
                    ]),
                )),
                SpecialDatetimeKind::Yesterday => Ok(NamedExpr::new(
                    vec![format!("DATE '{value}'")],
                    ScalarUDF::from(DateArithmetic::date_add_days(true)).call(vec![
                        ScalarUDF::from(CurrentDate::new(tz)).call(vec![]),
                        lit(-1_i32),
                    ]),
                )),
            };
        }
        let days = parse_date_string(&value).ok_or_else(|| {
            PlanError::invalid(format!(
                "[INVALID_TYPED_LITERAL] The value of the typed literal \"DATE\" is invalid: \
                '{value}'."
            ))
        })?;
        self.resolve_expression_literal(spec::Literal::Date32 { days: Some(days) }, state)
    }

    pub(super) fn resolve_expression_timestamp(
        &self,
        value: String,
        timestamp_type: spec::TimestampType,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let tz = Arc::clone(&self.config.session_timezone);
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

        // Per Spark `AstBuilder.scala`, evaluate special datetime shorthands BEFORE checking
        // whether a `Configured` literal contains an embedded timezone suffix. Defer clock-
        // dependent shorthands (`now`, `today`, `tomorrow`, `yesterday`) to runtime UDFs so
        // stored views re-evaluate them per query execution rather than freezing creation time.
        if let Some(kind) = parse_special_datetime(&value) {
            let is_ltz = match timestamp_type {
                spec::TimestampType::WithoutTimeZone => false,
                spec::TimestampType::WithLocalTimeZone => true,
                spec::TimestampType::Configured => !self.config.is_timestamp_ntz(),
            };
            let resolved_type = if is_ltz {
                spec::TimestampType::WithLocalTimeZone
            } else {
                spec::TimestampType::WithoutTimeZone
            };
            let display_name = format!("{literal_type} '{value}'");
            return match kind {
                SpecialDatetimeKind::Epoch => self.resolve_expression_literal(
                    spec::Literal::TimestampMicrosecond {
                        microseconds: Some(0),
                        timestamp_type: resolved_type,
                    },
                    state,
                ),
                SpecialDatetimeKind::Now => {
                    let expr = if is_ltz {
                        ScalarUDF::from(TimestampNow::new(tz, TimeUnit::Microsecond)).call(vec![])
                    } else {
                        ScalarUDF::from(LocalTimestamp::new(tz, 6)).call(vec![])
                    };
                    Ok(NamedExpr::new(vec![display_name], expr))
                }
                SpecialDatetimeKind::Today
                | SpecialDatetimeKind::Tomorrow
                | SpecialDatetimeKind::Yesterday => {
                    let today = ScalarUDF::from(CurrentDate::new(Arc::clone(&tz))).call(vec![]);
                    let date_expr = match kind {
                        SpecialDatetimeKind::Tomorrow => {
                            ScalarUDF::from(DateArithmetic::date_add_days(true))
                                .call(vec![today, lit(1_i32)])
                        }
                        SpecialDatetimeKind::Yesterday => {
                            ScalarUDF::from(DateArithmetic::date_add_days(true))
                                .call(vec![today, lit(-1_i32)])
                        }
                        _ => today,
                    };
                    let expr = if is_ltz {
                        ScalarUDF::from(
                            Timestamp::try_new(Some(tz), true, false)?.with_is_ltz(true),
                        )
                        .call(vec![date_expr])
                    } else {
                        // Typed `TIMESTAMP_NTZ 'today'/'tomorrow'/'yesterday'` literals are
                        // non-nullable (Spark `AstBuilder.scala`), unlike `CAST(date AS TIMESTAMP_NTZ)`.
                        cast(
                            cast(date_expr, DataType::Int64).mul(lit(MICROS_PER_DAY)),
                            DataType::Timestamp(TimeUnit::Microsecond, None),
                        )
                    };
                    Ok(NamedExpr::new(vec![display_name], expr))
                }
            };
        }

        let parsed = parse_timestamp_string(&value).ok_or_else(cannot_parse)?;
        let is_ltz = match timestamp_type {
            spec::TimestampType::WithoutTimeZone => false,
            spec::TimestampType::WithLocalTimeZone => true,
            spec::TimestampType::Configured => {
                !self.config.is_timestamp_ntz() || parsed.timezone.is_some()
            }
        };

        if parsed.just_time {
            if !is_ltz {
                return Err(cannot_parse());
            }
            if let Some(tz_str) = parsed.timezone.as_deref() {
                SparkTimeZone::parse_embedded(tz_str).map_err(|_| cannot_parse())?;
            }
            let [_, _, _, hour, minute, second, micros, ..] = parsed.segments;
            if !(0..24).contains(&hour)
                || !(0..60).contains(&minute)
                || !(0..60).contains(&second)
                || !(0..1_000_000).contains(&micros)
            {
                return Err(cannot_parse());
            }
            let display_name = format!("{literal_type} '{value}'");
            let expr =
                ScalarUDF::from(Timestamp::try_new(Some(tz), true, false)?.with_is_ltz(true))
                    .call(vec![lit(value)]);
            return Ok(NamedExpr::new(vec![display_name], expr));
        }

        let microseconds = parse_iso_timestamp_ticks(
            &value,
            TimeUnit::Microsecond,
            is_ltz,
            &self.config.spark_timezone,
            TimestampParseOptions {
                allow_tz_for_ntz: true,
                ..Default::default()
            },
        )
        .map_err(|err| match err {
            TimestampParseError::Overflow => PlanError::invalid(format!(
                "[DATETIME_OVERFLOW] Timestamp literal '{value}' overflows {literal_type}."
            )),
            TimestampParseError::InvalidSyntax | TimestampParseError::InvalidTimeZone(_) => {
                cannot_parse()
            }
        })?;

        let resolved_type = if is_ltz {
            spec::TimestampType::WithLocalTimeZone
        } else {
            spec::TimestampType::WithoutTimeZone
        };
        self.resolve_expression_literal(
            spec::Literal::TimestampMicrosecond {
                microseconds: Some(microseconds),
                timestamp_type: resolved_type,
            },
            state,
        )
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
