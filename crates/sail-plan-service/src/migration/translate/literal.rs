// SPDX-License-Identifier: Apache-2.0

use sail_common::spec;
use sail_plan_core::graph::{
    CallArgument, DataType, Expression, ExpressionId, ExpressionKind, IntervalUnit, TimeUnit,
    TimestampZone, TypedValue, Value,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::SpecTranslator;

impl SpecTranslator<'_> {
    pub(crate) fn translate_literal(
        &mut self,
        literal: &spec::Literal,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<ExpressionId> {
        let origin = self.origins.record("Literal", plan_id);
        let interval_meta = match literal {
            spec::Literal::IntervalYearMonth {
                start_field,
                end_field,
                ..
            } => spec::SparkIntervalMetadata::try_new(
                spec::IntervalUnit::YearMonth,
                *start_field,
                *end_field,
            )
            .ok()
            .flatten()
            .map(|m| (false, m)),
            spec::Literal::IntervalDayTimeMicrosecond {
                start_field,
                end_field,
                ..
            } => spec::SparkIntervalMetadata::try_new(
                spec::IntervalUnit::DayTime,
                *start_field,
                *end_field,
            )
            .ok()
            .flatten()
            .map(|m| (true, m)),
            _ => None,
        };
        let time_precision = match literal {
            spec::Literal::Time64Microsecond {
                precision: Some(p), ..
            } if *p < 6 => Some(*p),
            spec::Literal::Time64Nanosecond {
                precision: Some(p), ..
            } if *p < 9 => Some(*p),
            _ => None,
        };
        let typed_value = self.translate_literal_to_typed_value(literal)?;
        let lit_id = self.add_expression(Expression::new(
            ExpressionKind::Literal(typed_value),
            origin,
        ))?;
        if let Some(precision) = time_precision {
            let prec_lit = self.translate_literal(
                &spec::Literal::Int32 {
                    value: Some(i32::from(precision)),
                },
                plan_id,
            )?;
            let is_literal =
                self.translate_literal(&spec::Literal::Boolean { value: Some(true) }, plan_id)?;
            let fn_name = self.intern("spark_cast_to_time")?;
            return self
                .graph
                .add_named_call(
                    vec![fn_name],
                    vec![
                        CallArgument {
                            name: None,
                            expression: lit_id,
                        },
                        CallArgument {
                            name: None,
                            expression: prec_lit,
                        },
                        CallArgument {
                            name: None,
                            expression: is_literal,
                        },
                    ],
                    false,
                    false,
                    Some(true),
                    None,
                    None,
                    Vec::new(),
                    origin,
                )
                .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins));
        }
        if let Some((is_day_time, meta)) = interval_meta
            && let Ok(meta_json) = meta.to_json()
        {
            let meta_lit = self.translate_literal(
                &spec::Literal::Utf8 {
                    value: Some(meta_json),
                },
                plan_id,
            )?;
            let fn_name = self.intern(if is_day_time {
                "spark_cast_to_day_time_interval"
            } else {
                "spark_cast_to_year_month_interval"
            })?;
            return self
                .graph
                .add_named_call(
                    vec![fn_name],
                    vec![
                        CallArgument {
                            name: None,
                            expression: lit_id,
                        },
                        CallArgument {
                            name: None,
                            expression: meta_lit,
                        },
                    ],
                    false,
                    false,
                    Some(true),
                    None,
                    None,
                    Vec::new(),
                    origin,
                )
                .map_err(|e| PlanServiceError::from_plan_error(e, &self.origins));
        }
        Ok(lit_id)
    }

    pub(crate) fn translate_literal_to_typed_value(
        &mut self,
        literal: &spec::Literal,
    ) -> PlanServiceResult<TypedValue> {
        let (data_type, value) = match literal {
            spec::Literal::Null => (DataType::Null, None),
            spec::Literal::Boolean { value } => (DataType::Boolean, value.map(Value::Boolean)),
            spec::Literal::Int8 { value } => (DataType::Int8, value.map(Value::Int8)),
            spec::Literal::Int16 { value } => (DataType::Int16, value.map(Value::Int16)),
            spec::Literal::Int32 { value } => (DataType::Int32, value.map(Value::Int32)),
            spec::Literal::Int64 { value } => (DataType::Int64, value.map(Value::Int64)),
            spec::Literal::UInt8 { value } => (DataType::UInt8, value.map(Value::UInt8)),
            spec::Literal::UInt16 { value } => (DataType::UInt16, value.map(Value::UInt16)),
            spec::Literal::UInt32 { value } => (DataType::UInt32, value.map(Value::UInt32)),
            spec::Literal::UInt64 { value } => (DataType::UInt64, value.map(Value::UInt64)),
            spec::Literal::Float16 { value } => (
                DataType::Float16,
                value.map(|number| Value::Float16Bits(number.to_bits())),
            ),
            spec::Literal::Float32 { value } => (
                DataType::Float32,
                value.map(|number| Value::Float32Bits(number.to_bits())),
            ),
            spec::Literal::Float64 { value } => (
                DataType::Float64,
                value.map(|number| Value::Float64Bits(number.to_bits())),
            ),
            spec::Literal::Decimal128 {
                precision,
                scale,
                value,
            } => (
                DataType::Decimal128 {
                    precision: *precision,
                    scale: *scale,
                },
                value.map(Value::Decimal128),
            ),
            spec::Literal::Decimal256 {
                precision,
                scale,
                value,
            } => (
                DataType::Decimal256 {
                    precision: *precision,
                    scale: *scale,
                },
                value.map(|v| Value::Decimal256(v.to_le_bytes().to_vec())),
            ),
            spec::Literal::Utf8 { value } => {
                let value = value
                    .as_deref()
                    .map(|text| self.intern(text).map(Value::Utf8))
                    .transpose()?;
                (DataType::Utf8, value)
            }
            spec::Literal::LargeUtf8 { value } => {
                let value = value
                    .as_deref()
                    .map(|text| self.intern(text).map(Value::Utf8))
                    .transpose()?;
                (DataType::LargeUtf8, value)
            }
            spec::Literal::Utf8View { value } => {
                let value = value
                    .as_deref()
                    .map(|text| self.intern(text).map(Value::Utf8))
                    .transpose()?;
                (DataType::Utf8View, value)
            }
            spec::Literal::Binary { value } => (DataType::Binary, value.clone().map(Value::Binary)),
            spec::Literal::LargeBinary { value } => {
                (DataType::LargeBinary, value.clone().map(Value::Binary))
            }
            spec::Literal::BinaryView { value } => {
                (DataType::BinaryView, value.clone().map(Value::Binary))
            }
            spec::Literal::FixedSizeBinary { size, value } => (
                DataType::FixedSizeBinary { size: *size },
                value.clone().map(Value::Binary),
            ),
            spec::Literal::Date32 { days } => (DataType::Date32, days.map(Value::Date32)),
            spec::Literal::Date64 { milliseconds } => {
                (DataType::Date64, milliseconds.map(Value::Date64))
            }
            spec::Literal::Time32Second { seconds } => (
                DataType::Time32 {
                    unit: TimeUnit::Second,
                },
                seconds.map(Value::Time32),
            ),
            spec::Literal::Time32Millisecond { milliseconds } => (
                DataType::Time32 {
                    unit: TimeUnit::Millisecond,
                },
                milliseconds.map(Value::Time32),
            ),
            spec::Literal::Time64Microsecond { microseconds, .. } => (
                DataType::Time64 {
                    unit: TimeUnit::Microsecond,
                },
                microseconds.map(Value::Time64),
            ),
            spec::Literal::Time64Nanosecond { nanoseconds, .. } => (
                DataType::Time64 {
                    unit: TimeUnit::Nanosecond,
                },
                nanoseconds.map(Value::Time64),
            ),
            spec::Literal::TimestampSecond {
                seconds,
                timestamp_type,
            } => (
                DataType::Timestamp {
                    unit: TimeUnit::Second,
                    zone: self.timestamp_zone(timestamp_type),
                },
                seconds.map(Value::Timestamp),
            ),
            spec::Literal::TimestampMillisecond {
                milliseconds,
                timestamp_type,
            } => (
                DataType::Timestamp {
                    unit: TimeUnit::Millisecond,
                    zone: self.timestamp_zone(timestamp_type),
                },
                milliseconds.map(Value::Timestamp),
            ),
            spec::Literal::TimestampMicrosecond {
                microseconds,
                timestamp_type,
            } => (
                DataType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    zone: self.timestamp_zone(timestamp_type),
                },
                microseconds.map(Value::Timestamp),
            ),
            spec::Literal::TimestampNanosecond {
                nanoseconds,
                timestamp_type,
            } => (
                DataType::Timestamp {
                    unit: TimeUnit::Nanosecond,
                    zone: self.timestamp_zone(timestamp_type),
                },
                nanoseconds.map(Value::Timestamp),
            ),
            spec::Literal::DurationSecond { seconds } => (
                DataType::Duration {
                    unit: TimeUnit::Second,
                },
                seconds.map(Value::Duration),
            ),
            spec::Literal::DurationMillisecond { milliseconds } => (
                DataType::Duration {
                    unit: TimeUnit::Millisecond,
                },
                milliseconds.map(Value::Duration),
            ),
            spec::Literal::DurationMicrosecond { microseconds } => (
                DataType::Duration {
                    unit: TimeUnit::Microsecond,
                },
                microseconds.map(Value::Duration),
            ),
            spec::Literal::DurationNanosecond { nanoseconds } => (
                DataType::Duration {
                    unit: TimeUnit::Nanosecond,
                },
                nanoseconds.map(Value::Duration),
            ),
            spec::Literal::IntervalYearMonth { months, .. } => (
                DataType::Interval {
                    unit: IntervalUnit::YearMonth,
                },
                months.map(Value::IntervalYearMonth),
            ),
            spec::Literal::IntervalDayTimeMicrosecond { microseconds, .. } => (
                DataType::Duration {
                    unit: TimeUnit::Microsecond,
                },
                microseconds.map(Value::Duration),
            ),
            spec::Literal::IntervalDayTime { value } => (
                DataType::Interval {
                    unit: IntervalUnit::DayTime,
                },
                value.as_ref().map(|v| Value::IntervalDayTime {
                    days: v.days,
                    milliseconds: v.milliseconds,
                }),
            ),
            spec::Literal::IntervalMonthDayNano { value } => (
                DataType::Interval {
                    unit: IntervalUnit::MonthDayNanosecond,
                },
                value.as_ref().map(|v| Value::IntervalMonthDayNano {
                    months: v.months,
                    days: v.days,
                    nanoseconds: v.nanoseconds,
                }),
            ),
            other => {
                return Err(PlanServiceError::Unsupported(format!(
                    "literal {other:?} is not yet supported"
                )));
            }
        };
        let data_type = self.add_data_type(data_type)?;
        let value = value
            .map(|value| {
                self.graph
                    .add_value(value)
                    .map_err(|error| PlanServiceError::from_plan_error(error, &self.origins))
            })
            .transpose()?;
        Ok(TypedValue { data_type, value })
    }

    fn timestamp_zone(&self, timestamp_type: &spec::TimestampType) -> TimestampZone {
        match timestamp_type {
            spec::TimestampType::Configured => {
                if self.graph.context().semantic.default_timestamp_type_ntz {
                    TimestampZone::None
                } else {
                    TimestampZone::Local
                }
            }
            spec::TimestampType::WithLocalTimeZone => TimestampZone::Local,
            spec::TimestampType::WithoutTimeZone => TimestampZone::None,
        }
    }
}
