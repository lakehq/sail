// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use arrow::datatypes::Date32Type;
use datafusion_expr::expr::{self, FieldMetadata};
use sail_common::datetime::parse::{TimeParseError, parse_time_string_with_precision};
use sail_common::spec;
use sail_common_datafusion::extension::SessionExtensionAccessor;
use sail_common_datafusion::metadata::SPARK_TIME_PRECISION_METADATA_KEY;
use sail_common_datafusion::session::plan::PlanService;
use sail_common_datafusion::utils::datetime::{SparkZone, localize_with_fallback};
use sail_sql_analyzer::parser::{parse_date, parse_timestamp};

use crate::config::DefaultTimestampType;
use crate::error::{PlanError, PlanResult};
use crate::resolver::PlanResolver;
use crate::resolver::expression::NamedExpr;
use crate::resolver::state::PlanResolverState;

impl PlanResolver<'_> {
    pub(in crate::resolver) fn resolve_expression_literal(
        &self,
        literal: spec::Literal,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let mut metadata_entries: Vec<(String, String)> = Vec::new();
        if let Some(metadata) = literal.spark_interval_metadata()? {
            metadata_entries.push((
                spec::SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                metadata.to_json()?,
            ));
        }
        if let Some(precision) = literal.spark_time_precision() {
            metadata_entries.push((
                SPARK_TIME_PRECISION_METADATA_KEY.to_string(),
                precision.to_string(),
            ));
        }
        let field_metadata = (!metadata_entries.is_empty()).then(|| {
            FieldMetadata::from(metadata_entries.iter().cloned().collect::<HashMap<_, _>>())
        });
        let literal = self.resolve_literal(literal, state)?;
        let service = self.ctx.extension::<PlanService>()?;
        let name = service
            .plan_formatter()
            .literal_to_string(&literal, &self.config.session_timezone)?;
        let named = NamedExpr::new(vec![name], expr::Expr::Literal(literal, field_metadata));
        Ok(if metadata_entries.is_empty() {
            named
        } else {
            named.with_metadata(metadata_entries)
        })
    }

    pub(super) fn resolve_expression_date(
        &self,
        value: String,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let date = parse_date(&value)?;
        let literal = spec::Literal::Date32 {
            days: Some(Date32Type::from_naive_date(date.try_into()?)),
        };
        self.resolve_expression_literal(literal, state)
    }

    pub(super) fn resolve_expression_timestamp(
        &self,
        value: String,
        timestamp_type: spec::TimestampType,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let (datetime, timezone) = parse_timestamp(&value).and_then(|x| x.into_naive())?;
        // Zones in the literal and the session zone are resolved as Spark resolves them, so
        // aliases such as `IST` and offsets such as `+5:30` or `GMT+8` are accepted. A zone in
        // the literal must be valid even when the timestamp type ignores it.
        let localize = |zone: SparkZone| -> PlanResult<_> {
            Ok(match zone {
                SparkZone::Fixed(offset) => localize_with_fallback(&offset, &datetime)?,
                SparkZone::Named(tz) => localize_with_fallback(&tz, &datetime)?,
            })
        };
        let timezone = (!timezone.is_empty())
            .then(|| SparkZone::parse(timezone))
            .transpose()?;
        let (datetime, timestamp_type) = match (timestamp_type, timezone, self.config.default_timestamp_type) {
            (spec::TimestampType::Configured, None, DefaultTimestampType::TimestampLtz)
            | (spec::TimestampType::WithLocalTimeZone, None, _) => {
                let zone = SparkZone::parse(&self.config.session_timezone)?;
                (localize(zone)?, spec::TimestampType::WithLocalTimeZone)
            }
            (spec::TimestampType::Configured, Some(tz), _)
            | (spec::TimestampType::WithLocalTimeZone, Some(tz), _) => {
                (localize(tz)?, spec::TimestampType::WithLocalTimeZone)
            }
            (spec::TimestampType::Configured, None, DefaultTimestampType::TimestampNtz)
            // If the timestamp type is explicitly `TIMESTAMP_NTZ`, the time zone in the literal
            // is simply ignored.
            | (spec::TimestampType::WithoutTimeZone, _, _) => {
                (datetime.and_utc(), spec::TimestampType::WithoutTimeZone)
            }
        };
        // Convert to microseconds.
        // The parser accepts up to 9 digits (nanoseconds) for compatibility with Spark SQL syntax,
        // but Spark stores timestamps with microsecond precision (6 digits).
        // Nanoseconds beyond microsecond precision are truncated to match Spark behavior.
        let literal = spec::Literal::TimestampMicrosecond {
            microseconds: Some(datetime.timestamp_micros()),
            timestamp_type,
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
                precision: (frac_digits != 9).then_some(frac_digits),
            }
        } else {
            spec::Literal::Time64Microsecond {
                microseconds: Some(nanoseconds / 1_000),
                precision: None,
            }
        };
        self.resolve_expression_literal(literal, state)
    }
}
