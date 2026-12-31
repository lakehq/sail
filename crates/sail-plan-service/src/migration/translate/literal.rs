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
        let typed_value = self.translate_literal_to_typed_value(literal)?;
        let lit_id = self.add_expression(Expression::new(
            ExpressionKind::Literal(typed_value),
            origin,
        ))?;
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
            spec::Literal::Time64Microsecond { microseconds } => (
                DataType::Time64 {
                    unit: TimeUnit::Microsecond,
                },
                microseconds.map(Value::Time64),
            ),
            spec::Literal::Time64Nanosecond { nanoseconds } => (
                DataType::Time64 {
                    unit: TimeUnit::Nanosecond,
                },
                nanoseconds.map(Value::Time64),
            ),
            spec::Literal::TimestampSecond {
                seconds,
                timestamp_type,
            } => {
                let zone = self.timestamp_zone(timestamp_type);
                let val = seconds
                    .map(|v| self.make_timestamp_value(v, TimeUnit::Second, zone))
                    .transpose()?;
                (
                    DataType::Timestamp {
                        unit: TimeUnit::Second,
                        zone,
                    },
                    val,
                )
            }
            spec::Literal::TimestampMillisecond {
                milliseconds,
                timestamp_type,
            } => {
                let zone = self.timestamp_zone(timestamp_type);
                let val = milliseconds
                    .map(|v| self.make_timestamp_value(v, TimeUnit::Millisecond, zone))
                    .transpose()?;
                (
                    DataType::Timestamp {
                        unit: TimeUnit::Millisecond,
                        zone,
                    },
                    val,
                )
            }
            spec::Literal::TimestampMicrosecond {
                microseconds,
                timestamp_type,
            } => {
                let zone = self.timestamp_zone(timestamp_type);
                let val = microseconds
                    .map(|v| self.make_timestamp_value(v, TimeUnit::Microsecond, zone))
                    .transpose()?;
                (
                    DataType::Timestamp {
                        unit: TimeUnit::Microsecond,
                        zone,
                    },
                    val,
                )
            }
            spec::Literal::TimestampNanosecond {
                nanoseconds,
                timestamp_type,
            } => {
                let zone = self.timestamp_zone(timestamp_type);
                let val = nanoseconds
                    .map(|v| self.make_timestamp_value(v, TimeUnit::Nanosecond, zone))
                    .transpose()?;
                (
                    DataType::Timestamp {
                        unit: TimeUnit::Nanosecond,
                        zone,
                    },
                    val,
                )
            }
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

    fn make_timestamp_value(
        &mut self,
        raw: i64,
        unit: TimeUnit,
        zone: TimestampZone,
    ) -> PlanServiceResult<Value> {
        let display_str = self.format_timestamp_literal(raw, unit, zone);
        let display = display_str.map(|s| self.intern(&s)).transpose()?;
        Ok(Value::Timestamp {
            value: raw,
            display,
        })
    }

    fn format_timestamp_literal(
        &self,
        raw: i64,
        unit: TimeUnit,
        zone: TimestampZone,
    ) -> Option<String> {
        use chrono::Timelike;
        let utc = match unit {
            TimeUnit::Second => chrono::DateTime::from_timestamp(raw, 0)?,
            TimeUnit::Millisecond => chrono::DateTime::from_timestamp_millis(raw)?,
            TimeUnit::Microsecond => chrono::DateTime::from_timestamp_micros(raw)?,
            TimeUnit::Nanosecond => chrono::DateTime::from_timestamp_nanos(raw),
        };
        let (prefix, naive) = match zone {
            TimestampZone::None => ("TIMESTAMP_NTZ", utc.naive_utc()),
            TimestampZone::Local | TimestampZone::Named(_) => {
                let tz_name = match zone {
                    TimestampZone::Named(sym) => self
                        .graph
                        .symbols()
                        .get(sym)
                        .unwrap_or(&self.graph.context().semantic.session_timezone),
                    _ => &self.graph.context().semantic.session_timezone,
                };
                let naive = match sail_common_datafusion::utils::datetime::SparkZone::parse(tz_name)
                {
                    Ok(sail_common_datafusion::utils::datetime::SparkZone::Fixed(offset)) => {
                        utc.with_timezone(&offset).naive_local()
                    }
                    Ok(sail_common_datafusion::utils::datetime::SparkZone::Named(tz)) => {
                        utc.with_timezone(&tz).naive_local()
                    }
                    Err(_) => utc.naive_utc(),
                };
                ("TIMESTAMP", naive)
            }
        };
        let base = naive.format("%Y-%m-%d %H:%M:%S");
        let nanos = naive.nanosecond();
        if nanos == 0 {
            Some(format!("{prefix} '{base}'"))
        } else {
            let frac = format!("{nanos:09}");
            let trimmed = frac.trim_end_matches('0');
            Some(format!("{prefix} '{base}.{trimmed}'"))
        }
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
