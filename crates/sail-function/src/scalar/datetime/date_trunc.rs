// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, PrimitiveArray};
use datafusion::arrow::datatypes::{
    ArrowTimestampType, DataType, FieldRef, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, internal_err};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    ColumnarValue, Documentation, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_functions::datetime::date_trunc::DateTruncFunc;
use sail_common::datetime::calendar::{
    MICROS_PER_DAY, MICROS_PER_HOUR, MICROS_PER_MILLI, MICROS_PER_MINUTE, MICROS_PER_SECOND,
    NANOS_PER_MICRO, civil_from_days_i128, days_from_civil_i128, ticks_per_second,
};
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DateTrunc {
    inner: DateTruncFunc,
    timezone: Option<Arc<str>>,
}

impl Default for DateTrunc {
    fn default() -> Self {
        Self::new()
    }
}

impl DateTrunc {
    pub fn new() -> Self {
        Self {
            inner: DateTruncFunc::new(),
            timezone: None,
        }
    }

    pub fn with_timezone(mut self, timezone: Option<Arc<str>>) -> Self {
        self.timezone = timezone;
        self
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }
}

impl ScalarUDFImpl for DateTrunc {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `TruncInstant.nullable = true`, unconditional.
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/datetimeExpressions.scala#L2287>
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let field = self.inner.return_field_from_args(args)?;
        Ok(Arc::new(field.as_ref().clone().with_nullable(true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if let [ColumnarValue::Scalar(part), value] = args.args.as_slice()
            && let Some(Some(part_str)) = part.try_as_str()
            && let Some(unit) = TruncUnit::parse(part_str)
            && let DataType::Timestamp(time_unit, tz_opt) = value.data_type()
        {
            let tz = match tz_opt.as_ref() {
                Some(label) => {
                    let effective = self.timezone.as_deref().unwrap_or(label.as_ref());
                    SparkTimeZone::parse(effective).map_err(|_| {
                        exec_datafusion_err!(
                            "[INVALID_TIMEZONE] The timezone: {effective:?} is invalid."
                        )
                    })?
                }
                None => SparkTimeZone::UTC,
            };
            return match value {
                ColumnarValue::Scalar(scalar) => {
                    let mut span = None;
                    let truncated = match scalar {
                        ScalarValue::TimestampSecond(v, tz_label) => ScalarValue::TimestampSecond(
                            v.map(|ticks| {
                                trunc_timestamp_ticks(ticks, TimeUnit::Second, unit, tz, &mut span)
                                    .ok_or_else(|| {
                                        exec_datafusion_err!("Timestamp {ticks} out of range")
                                    })
                            })
                            .transpose()?,
                            tz_label.clone(),
                        ),
                        ScalarValue::TimestampMillisecond(v, tz_label) => {
                            ScalarValue::TimestampMillisecond(
                                v.map(|ticks| {
                                    trunc_timestamp_ticks(
                                        ticks,
                                        TimeUnit::Millisecond,
                                        unit,
                                        tz,
                                        &mut span,
                                    )
                                    .ok_or_else(|| {
                                        exec_datafusion_err!("Timestamp {ticks} out of range")
                                    })
                                })
                                .transpose()?,
                                tz_label.clone(),
                            )
                        }
                        ScalarValue::TimestampMicrosecond(v, tz_label) => {
                            ScalarValue::TimestampMicrosecond(
                                v.map(|ticks| {
                                    trunc_timestamp_micros(ticks, unit, tz, &mut span).ok_or_else(
                                        || exec_datafusion_err!("Timestamp {ticks} out of range"),
                                    )
                                })
                                .transpose()?,
                                tz_label.clone(),
                            )
                        }
                        ScalarValue::TimestampNanosecond(v, tz_label) => {
                            ScalarValue::TimestampNanosecond(
                                v.map(|ticks| {
                                    trunc_timestamp_ticks(
                                        ticks,
                                        TimeUnit::Nanosecond,
                                        unit,
                                        tz,
                                        &mut span,
                                    )
                                    .ok_or_else(|| {
                                        exec_datafusion_err!("Timestamp {ticks} out of range")
                                    })
                                })
                                .transpose()?,
                                tz_label.clone(),
                            )
                        }
                        _ => return self.inner.invoke_with_args(args),
                    };
                    Ok(ColumnarValue::Scalar(truncated))
                }
                ColumnarValue::Array(array) => {
                    let result = match time_unit {
                        TimeUnit::Second => {
                            trunc_array_typed::<TimestampSecondType>(array, unit, tz, tz_opt)?
                        }
                        TimeUnit::Millisecond => {
                            trunc_array_typed::<TimestampMillisecondType>(array, unit, tz, tz_opt)?
                        }
                        TimeUnit::Microsecond => {
                            trunc_array_typed::<TimestampMicrosecondType>(array, unit, tz, tz_opt)?
                        }
                        TimeUnit::Nanosecond => {
                            trunc_array_typed::<TimestampNanosecondType>(array, unit, tz, tz_opt)?
                        }
                    };
                    Ok(ColumnarValue::Array(result))
                }
            };
        }
        self.inner.invoke_with_args(args)
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    // A window ordered by a comparison needs timestamp bounds on both sides.
    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval> {
        let [_, timestamp] = input else {
            return internal_err!("date_trunc expects two arguments");
        };
        Interval::make_unbounded(&timestamp.data_type())
    }

    fn output_ordering(&self, input: &[ExprProperties]) -> Result<SortProperties> {
        self.inner.output_ordering(input)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TruncUnit {
    Microsecond,
    Millisecond,
    Second,
    Minute,
    Hour,
    Day,
    Week,
    Month,
    Quarter,
    Year,
}

impl TruncUnit {
    fn parse(unit: &str) -> Option<Self> {
        if unit.eq_ignore_ascii_case("microsecond") {
            Some(Self::Microsecond)
        } else if unit.eq_ignore_ascii_case("millisecond") {
            Some(Self::Millisecond)
        } else if unit.eq_ignore_ascii_case("second") {
            Some(Self::Second)
        } else if unit.eq_ignore_ascii_case("minute") {
            Some(Self::Minute)
        } else if unit.eq_ignore_ascii_case("hour") {
            Some(Self::Hour)
        } else if unit.eq_ignore_ascii_case("day") || unit.eq_ignore_ascii_case("dd") {
            Some(Self::Day)
        } else if unit.eq_ignore_ascii_case("week") {
            Some(Self::Week)
        } else if unit.eq_ignore_ascii_case("month")
            || unit.eq_ignore_ascii_case("mon")
            || unit.eq_ignore_ascii_case("mm")
        {
            Some(Self::Month)
        } else if unit.eq_ignore_ascii_case("quarter") {
            Some(Self::Quarter)
        } else if unit.eq_ignore_ascii_case("year")
            || unit.eq_ignore_ascii_case("yyyy")
            || unit.eq_ignore_ascii_case("yy")
        {
            Some(Self::Year)
        } else {
            None
        }
    }
}

fn trunc_array_typed<T: ArrowTimestampType>(
    array: &ArrayRef,
    unit: TruncUnit,
    tz: SparkTimeZone,
    tz_label: Option<Arc<str>>,
) -> Result<ArrayRef> {
    let prim = array.as_primitive_opt::<T>().ok_or_else(|| {
        exec_datafusion_err!(
            "date_trunc expected timestamp array, got {}",
            array.data_type()
        )
    })?;
    let mut span = None;
    let out: PrimitiveArray<T> = prim
        .iter()
        .map(|value| {
            value
                .map(|ticks| {
                    trunc_timestamp_ticks(ticks, T::UNIT, unit, tz, &mut span)
                        .ok_or_else(|| exec_datafusion_err!("Timestamp {ticks} out of range"))
                })
                .transpose()
        })
        .collect::<Result<_>>()?;
    Ok(Arc::new(out.with_timezone_opt(tz_label)))
}

fn truncate_local_micros(local: i128, unit: TruncUnit) -> Option<i128> {
    match unit {
        TruncUnit::Minute => Some(local - local.rem_euclid(i128::from(MICROS_PER_MINUTE))),
        TruncUnit::Hour => Some(local - local.rem_euclid(i128::from(MICROS_PER_HOUR))),
        TruncUnit::Day => Some(local - local.rem_euclid(i128::from(MICROS_PER_DAY))),
        TruncUnit::Week => {
            let local_days = local.div_euclid(i128::from(MICROS_PER_DAY));
            // 1970-01-01 was a Thursday (offset 3 from Monday).
            let days_since_monday = (local_days + 3).rem_euclid(7);
            let monday_days = local_days.checked_sub(days_since_monday)?;
            monday_days.checked_mul(i128::from(MICROS_PER_DAY))
        }
        TruncUnit::Month => {
            let local_days = local.div_euclid(i128::from(MICROS_PER_DAY));
            let (year, month, _) = civil_from_days_i128(local_days)?;
            days_from_civil_i128(year, month, 1)?.checked_mul(i128::from(MICROS_PER_DAY))
        }
        TruncUnit::Quarter => {
            let local_days = local.div_euclid(i128::from(MICROS_PER_DAY));
            let (year, month, _) = civil_from_days_i128(local_days)?;
            let first_month = ((month - 1) / 3) * 3 + 1;
            days_from_civil_i128(year, first_month, 1)?.checked_mul(i128::from(MICROS_PER_DAY))
        }
        TruncUnit::Year => {
            let local_days = local.div_euclid(i128::from(MICROS_PER_DAY));
            let (year, _, _) = civil_from_days_i128(local_days)?;
            days_from_civil_i128(year, 1, 1)?.checked_mul(i128::from(MICROS_PER_DAY))
        }
        TruncUnit::Microsecond | TruncUnit::Millisecond | TruncUnit::Second => Some(local),
    }
}

/// Spark's `DateTimeUtils.truncTimestamp` implemented over [`SparkTimeZone`] with a per-batch
/// [`UtcSpan`] cache, preserving distinct DST fall-back overlap hours (`-04:00` vs `-05:00`),
/// pre-1677 / post-2099 dates, `SystemV/*DT`, and sub-minute offsets (`+05:30:45`).
fn trunc_timestamp_micros(
    micros: i64,
    unit: TruncUnit,
    tz: SparkTimeZone,
    utc_span: &mut Option<UtcSpan>,
) -> Option<i64> {
    match unit {
        TruncUnit::Microsecond => return Some(micros),
        TruncUnit::Millisecond => return micros.checked_sub(micros.rem_euclid(MICROS_PER_MILLI)),
        TruncUnit::Second => return micros.checked_sub(micros.rem_euclid(MICROS_PER_SECOND)),
        _ => {}
    }

    let orig_offset_secs =
        tz.offset_secs_at_utc_ticks_with_span(micros, TimeUnit::Microsecond, utc_span);
    let orig_offset_micros = i128::from(orig_offset_secs) * i128::from(MICROS_PER_SECOND);
    let local = i128::from(micros) + orig_offset_micros;
    let truncated_local = truncate_local_micros(local, unit)?;

    if let Ok(candidate) = i64::try_from(truncated_local - orig_offset_micros)
        && (tz.fixed_offset_secs().is_some()
            || tz.offset_secs_at_utc_ticks_with_span(candidate, TimeUnit::Microsecond, utc_span)
                == orig_offset_secs)
    {
        return Some(candidate);
    }

    let (preferred, at_start_of_day) = match unit {
        TruncUnit::Minute | TruncUnit::Hour | TruncUnit::Day => (Some(orig_offset_secs), false),
        _ => (None, true),
    };
    let utc_i128 = tz.local_to_utc_micros_wide_i128(truncated_local, preferred, at_start_of_day)?;
    i64::try_from(utc_i128).ok()
}

fn trunc_timestamp_ticks(
    ticks: i64,
    time_unit: TimeUnit,
    unit: TruncUnit,
    tz: SparkTimeZone,
    utc_span: &mut Option<UtcSpan>,
) -> Option<i64> {
    match time_unit {
        TimeUnit::Microsecond => trunc_timestamp_micros(ticks, unit, tz, utc_span),
        TimeUnit::Nanosecond => match unit {
            TruncUnit::Microsecond => ticks.checked_sub(ticks.rem_euclid(NANOS_PER_MICRO)),
            TruncUnit::Millisecond => {
                ticks.checked_sub(ticks.rem_euclid(MICROS_PER_MILLI * NANOS_PER_MICRO))
            }
            TruncUnit::Second => {
                ticks.checked_sub(ticks.rem_euclid(MICROS_PER_SECOND * NANOS_PER_MICRO))
            }
            _ => trunc_timestamp_micros(ticks.div_euclid(NANOS_PER_MICRO), unit, tz, utc_span)?
                .checked_mul(NANOS_PER_MICRO),
        },
        TimeUnit::Second | TimeUnit::Millisecond => {
            match (time_unit, unit) {
                (
                    TimeUnit::Second,
                    TruncUnit::Microsecond | TruncUnit::Millisecond | TruncUnit::Second,
                )
                | (TimeUnit::Millisecond, TruncUnit::Microsecond | TruncUnit::Millisecond) => {
                    return Some(ticks);
                }
                (TimeUnit::Millisecond, TruncUnit::Second) => {
                    return ticks.checked_sub(ticks.rem_euclid(1_000));
                }
                _ => {}
            }
            let scale = i128::from(MICROS_PER_SECOND / ticks_per_second(time_unit));
            let orig_offset_secs =
                tz.offset_secs_at_utc_ticks_with_span(ticks, time_unit, utc_span);
            let orig_offset_micros = i128::from(orig_offset_secs) * i128::from(MICROS_PER_SECOND);
            let local = i128::from(ticks).checked_mul(scale)? + orig_offset_micros;
            let truncated_local = truncate_local_micros(local, unit)?;
            if let Ok(candidate) =
                i64::try_from((truncated_local - orig_offset_micros).div_euclid(scale))
                && (tz.fixed_offset_secs().is_some()
                    || tz.offset_secs_at_utc_ticks_with_span(candidate, time_unit, utc_span)
                        == orig_offset_secs)
            {
                return Some(candidate);
            }
            let (preferred, at_start_of_day) = match unit {
                TruncUnit::Minute | TruncUnit::Hour | TruncUnit::Day => {
                    (Some(orig_offset_secs), false)
                }
                _ => (None, true),
            };
            let utc_i128 =
                tz.local_to_utc_micros_wide_i128(truncated_local, preferred, at_start_of_day)?;
            i64::try_from(utc_i128.div_euclid(scale)).ok()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_trunc_out_of_nanosecond_range() {
        let utc = SparkTimeZone::UTC;
        let los_angeles = SparkTimeZone::parse("America/Los_Angeles").unwrap_or(SparkTimeZone::UTC);
        let mut span = None;
        // 1582-10-15 05:30:00 UTC
        let micros = -12_219_273_000_000_000;
        assert_eq!(
            trunc_timestamp_micros(micros, TruncUnit::Day, utc, &mut span),
            Some(-12_219_292_800_000_000)
        );
        assert_eq!(
            trunc_timestamp_micros(micros, TruncUnit::Hour, utc, &mut span),
            Some(-12_219_274_800_000_000)
        );
        assert_eq!(
            trunc_timestamp_micros(micros, TruncUnit::Month, utc, &mut span),
            Some(-12_220_502_400_000_000)
        );
        // 1582-10-14 21:37:02 in local mean time (-07:52:58), whose day starts at 07:52:58 UTC.
        span = None;
        assert_eq!(
            trunc_timestamp_micros(micros, TruncUnit::Day, los_angeles, &mut span),
            Some(-12_219_350_822_000_000)
        );
    }
}
