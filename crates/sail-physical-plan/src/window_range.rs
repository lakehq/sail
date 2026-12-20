// SPDX-License-Identifier: Apache-2.0

//! Spark-compatible user-defined window function ([`SparkTemporalRangeUdwf`]) for temporal
//! (`TIMESTAMP_LTZ`, `TIMESTAMP_NTZ`, `Date32`, `Date64`) `RANGE` window frames with finite
//! offset bounds across all Spark time zones (IANA DST transitions, sub-minute fixed offsets,
//! OpenJDK `SystemV/*DT` zones, and wide proleptic Gregorian years).
//!
//! Executes natively inside DataFusion's `WindowAggExec` as a `StandardWindowExpr(WindowUDFExpr)`
//! with `uses_window_frame() == false` and `supports_bounded_execution() == false`, preserving
//! full DataFusion window optimizations and native distributed protobuf serialization.

use std::ops::Range;
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray, new_empty_array};
use datafusion::arrow::compute::{SortOptions, cast as arrow_cast, filter as arrow_filter};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Date64Type, FieldRef, SchemaRef, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion::functions_window::nth_value::NthValue;
use datafusion::logical_expr::function::{
    ExpressionArgs, PartitionEvaluatorArgs, WindowUDFFieldArgs,
};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::aggregate::{AggregateExprBuilder, AggregateFunctionExpr};
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_datafusion_err, internal_err,
};
use datafusion_expr::{
    Accumulator, AggregateUDF, LimitEffect, PartitionEvaluator, ReversedUDWF, Signature,
    Volatility, WindowFrame, WindowFrameBound, WindowFrameUnits, WindowUDF, WindowUDFImpl,
};
use sail_common::datetime::calendar::{
    MICROS_PER_DAY, MILLIS_PER_DAY, MILLIS_PER_SECOND, NANOS_PER_DAY, NANOS_PER_MICRO,
    NANOS_PER_SECOND, add_months_civil, civil_from_days_i128, civil_from_days_wide,
    civil_to_micros_i128, date32_add_days, date32_add_months, days_from_civil_i128,
};
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_function::window::FirstLastValue;

pub const SPARK_TEMPORAL_RANGE_UDWF_NAME: &str = "spark_temporal_range";

fn bound_has_finite_offset(bound: &WindowFrameBound) -> bool {
    match bound {
        WindowFrameBound::Preceding(sv) | WindowFrameBound::Following(sv) => !sv.is_null(),
        WindowFrameBound::CurrentRow => false,
    }
}

/// Returns `true` when `frame` is a `RANGE` window frame with at least one finite offset bound.
pub fn frame_has_finite_range_offset(frame: &WindowFrame) -> bool {
    frame.units == WindowFrameUnits::Range
        && (bound_has_finite_offset(&frame.start_bound)
            || bound_has_finite_offset(&frame.end_bound))
}

/// Returns `true` when `udwf` evaluates over the window frame (e.g. `first_value`, `last_value`,
/// `nth_value`) and therefore needs custom temporal `RANGE` frame bounds.
pub fn is_frame_using_udwf(udwf: &WindowUDF) -> bool {
    udwf.inner().is::<FirstLastValue>() || udwf.inner().is::<NthValue>()
}

/// Underlying window function wrapped by [`SparkTemporalRangeUdwf`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TemporalRangeInner {
    Aggregate {
        udaf: Arc<AggregateUDF>,
        distinct: bool,
    },
    WindowUdf {
        udwf: Arc<WindowUDF>,
    },
}

/// Configuration for [`SparkTemporalRangeUdwf`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TemporalRangeConfig {
    pub inner: TemporalRangeInner,
    pub window_frame: Arc<WindowFrame>,
    pub sort_options: SortOptions,
    pub timezone: Arc<str>,
    pub spark_tz: SparkTimeZone,
    pub inner_arg_count: usize,
    pub has_filter: bool,
    pub ignore_nulls: bool,
    pub input_schema: SchemaRef,
}

/// User-defined window function evaluating Spark temporal `RANGE` frames inside native
/// DataFusion `WindowAggExec`.
///
/// Arguments are packed in order: `[inner_args..., order_by_expr, optional filter_expr]`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SparkTemporalRangeUdwf {
    config: TemporalRangeConfig,
    signature: Signature,
}

impl SparkTemporalRangeUdwf {
    pub fn new(config: TemporalRangeConfig) -> Self {
        Self {
            config,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    pub fn config(&self) -> &TemporalRangeConfig {
        &self.config
    }
}

impl WindowUDFImpl for SparkTemporalRangeUdwf {
    fn name(&self) -> &str {
        SPARK_TEMPORAL_RANGE_UDWF_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn expressions(&self, expr_args: ExpressionArgs) -> Vec<Arc<dyn PhysicalExpr>> {
        let input_exprs = expr_args.input_exprs();
        let input_fields = expr_args.input_fields();
        let inner_count = self.config.inner_arg_count;
        let inner_exprs = input_exprs.get(..inner_count).unwrap_or(input_exprs);
        let inner_fields = input_fields.get(..inner_count).unwrap_or(input_fields);
        let mut exprs = match &self.config.inner {
            TemporalRangeInner::Aggregate { .. } => inner_exprs.to_vec(),
            TemporalRangeInner::WindowUdf { udwf } => {
                udwf.expressions(ExpressionArgs::new(inner_exprs, inner_fields))
            }
        };
        if let Some(tail) = input_exprs.get(inner_count..) {
            exprs.extend(tail.iter().cloned());
        }
        exprs
    }

    fn partition_evaluator(
        &self,
        args: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        let inner_count = self.config.inner_arg_count;
        let expected_total = inner_count + 1 + usize::from(self.config.has_filter);
        let input_exprs = args.input_exprs();
        let input_fields = args.input_fields();
        if input_exprs.len() != expected_total || input_fields.len() != expected_total {
            return internal_err!(
                "spark_temporal_range expected {expected_total} arguments, got {} exprs and {} fields",
                input_exprs.len(),
                input_fields.len()
            );
        }

        let inner_exprs = input_exprs
            .get(..inner_count)
            .ok_or_else(|| internal_datafusion_err!("inner expression slice out of bounds"))?;
        let inner_fields = input_fields
            .get(..inner_count)
            .ok_or_else(|| internal_datafusion_err!("inner field slice out of bounds"))?;

        let start_bound = compile_bound(
            &self.config.window_frame.start_bound,
            true,
            self.config.sort_options.descending,
        )?;
        let end_bound = compile_bound(
            &self.config.window_frame.end_bound,
            false,
            self.config.sort_options.descending,
        )?;

        let (inner, output_field) = match &self.config.inner {
            TemporalRangeInner::Aggregate { udaf, distinct } => {
                let aggregate = Arc::new(
                    AggregateExprBuilder::new(Arc::clone(udaf), inner_exprs.to_vec())
                        .schema(Arc::clone(&self.config.input_schema))
                        .alias(udaf.name())
                        .with_ignore_nulls(self.config.ignore_nulls)
                        .with_distinct(*distinct)
                        .build()?,
                );
                let field = aggregate.field();
                (TemporalRangeEvaluatorInner::Aggregate(aggregate), field)
            }
            TemporalRangeInner::WindowUdf { udwf } => {
                let evaluator = udwf.partition_evaluator_factory(PartitionEvaluatorArgs::new(
                    inner_exprs,
                    inner_fields,
                    false,
                    self.config.ignore_nulls,
                ))?;
                let field = udwf.field(WindowUDFFieldArgs::new(inner_fields, udwf.name()))?;
                (TemporalRangeEvaluatorInner::WindowUdf(evaluator), field)
            }
        };

        Ok(Box::new(SparkTemporalRangeEvaluator {
            inner,
            output_field,
            start_bound,
            end_bound,
            sort_options: self.config.sort_options,
            spark_tz: self.config.spark_tz,
            has_filter: self.config.has_filter,
        }))
    }

    fn field(&self, field_args: WindowUDFFieldArgs) -> Result<FieldRef> {
        let inner_fields = field_args
            .input_fields()
            .get(..self.config.inner_arg_count)
            .ok_or_else(|| {
                internal_datafusion_err!(
                    "spark_temporal_range expected at least {} inner arguments, got {}",
                    self.config.inner_arg_count,
                    field_args.input_fields().len()
                )
            })?;
        match &self.config.inner {
            TemporalRangeInner::Aggregate { udaf, .. } => {
                let field = udaf.return_field(inner_fields)?;
                Ok(Arc::new(
                    field.as_ref().clone().with_name(field_args.name()),
                ))
            }
            TemporalRangeInner::WindowUdf { udwf } => {
                udwf.field(WindowUDFFieldArgs::new(inner_fields, field_args.name()))
            }
        }
    }

    fn sort_options(&self) -> Option<SortOptions> {
        // Month-end clamping and DST transitions make temporal RANGE frames non-monotonic,
        // so the output does not guarantee any ordering.
        None
    }

    fn reverse_expr(&self) -> ReversedUDWF {
        ReversedUDWF::NotSupported
    }

    fn limit_effect(&self, _args: &[Arc<dyn PhysicalExpr>]) -> LimitEffect {
        LimitEffect::Unknown
    }
}

#[derive(Debug)]
enum TemporalRangeEvaluatorInner {
    Aggregate(Arc<AggregateFunctionExpr>),
    WindowUdf(Box<dyn PartitionEvaluator>),
}

#[derive(Debug)]
struct SparkTemporalRangeEvaluator {
    inner: TemporalRangeEvaluatorInner,
    output_field: FieldRef,
    start_bound: CompiledBound,
    end_bound: CompiledBound,
    sort_options: SortOptions,
    spark_tz: SparkTimeZone,
    has_filter: bool,
}

impl PartitionEvaluator for SparkTemporalRangeEvaluator {
    fn evaluate_all(&mut self, values: &[ArrayRef], num_rows: usize) -> Result<ArrayRef> {
        if num_rows == 0 {
            return Ok(new_empty_array(self.output_field.data_type()));
        }
        let tail_len = 1 + usize::from(self.has_filter);
        let order_idx = values.len().checked_sub(tail_len).ok_or_else(|| {
            internal_datafusion_err!(
                "spark_temporal_range received {} evaluated values, expected at least {tail_len}",
                values.len()
            )
        })?;
        let order_array = values
            .get(order_idx)
            .ok_or_else(|| internal_datafusion_err!("missing order_by array"))?;
        let inner_values = values
            .get(..order_idx)
            .ok_or_else(|| internal_datafusion_err!("inner values slice out of bounds"))?;
        let ranges = calculate_temporal_range_frames(
            order_array,
            self.sort_options,
            self.start_bound,
            self.end_bound,
            self.spark_tz,
        )?;

        match &mut self.inner {
            TemporalRangeEvaluatorInner::Aggregate(aggregate) => {
                let filter_arr = if self.has_filter {
                    let raw = values.get(order_idx + 1).ok_or_else(|| {
                        internal_datafusion_err!("missing window FILTER predicate array")
                    })?;
                    let bool_arr = if raw.data_type() == &DataType::Null {
                        Arc::new(BooleanArray::new_null(num_rows)) as ArrayRef
                    } else if raw.as_boolean_opt().is_some() {
                        Arc::clone(raw)
                    } else if unwrap_dictionary_and_ree(raw.data_type()) == &DataType::Boolean {
                        arrow_cast(raw.as_ref(), &DataType::Boolean)?
                    } else {
                        return internal_err!(
                            "Expected BooleanArray for window aggregate FILTER predicate, got {:?}",
                            raw.data_type()
                        );
                    };
                    Some(bool_arr)
                } else {
                    None
                };
                let filter_mask = filter_arr
                    .as_deref()
                    .map(|arr| {
                        arr.as_boolean_opt().ok_or_else(|| {
                            internal_datafusion_err!(
                                "Expected BooleanArray for window aggregate FILTER predicate, got {:?}",
                                arr.data_type()
                            )
                        })
                    })
                    .transpose()?;
                evaluate_aggregate_over_ranges(aggregate, inner_values, &ranges, filter_mask)
            }
            TemporalRangeEvaluatorInner::WindowUdf(evaluator) => {
                let eval_values = values
                    .get(..=order_idx)
                    .ok_or_else(|| internal_datafusion_err!("UDWF values slice out of bounds"))?;
                evaluator.evaluate_ranges(eval_values, &ranges)
            }
        }
    }

    fn uses_window_frame(&self) -> bool {
        false
    }

    fn supports_bounded_execution(&self) -> bool {
        false
    }
}

#[inline]
fn datetime_overflow_err() -> datafusion_common::DataFusionError {
    exec_datafusion_err!(
        "[DATETIME_OVERFLOW] Datetime operation overflow in RANGE window frame; long overflow."
    )
}

/// Signed calendar/physical interval offset `(months, days, nanos)` widened before negation so
/// `i32::MIN` and `i64::MIN` bounds never overflow during sign flipping.
#[derive(Clone, Copy, Debug)]
struct SignedRangeDelta {
    months: i64,
    days: i64,
    nanos: i128,
}

fn extract_signed_range_delta(bound: &ScalarValue, sign: i128) -> Result<SignedRangeDelta> {
    let sign_i64 = i64::try_from(sign).map_err(|_| datetime_overflow_err())?;
    match bound {
        ScalarValue::IntervalYearMonth(Some(m)) => Ok(SignedRangeDelta {
            months: i64::from(*m) * sign_i64,
            days: 0,
            nanos: 0,
        }),
        ScalarValue::IntervalMonthDayNano(Some(mdn)) => Ok(SignedRangeDelta {
            months: i64::from(mdn.months) * sign_i64,
            days: i64::from(mdn.days) * sign_i64,
            nanos: i128::from(mdn.nanoseconds) * sign,
        }),
        ScalarValue::IntervalDayTime(Some(dt)) => {
            let signed_days = i128::from(dt.days) * sign;
            let signed_ms = i128::from(dt.milliseconds) * sign;
            let extra_days = signed_ms / i128::from(MILLIS_PER_DAY);
            let rem_ms = signed_ms % i128::from(MILLIS_PER_DAY);
            let days =
                i64::try_from(signed_days + extra_days).map_err(|_| datetime_overflow_err())?;
            Ok(SignedRangeDelta {
                months: 0,
                days,
                nanos: rem_ms * 1_000_000,
            })
        }
        ScalarValue::DurationSecond(Some(s)) => {
            let total_secs = i128::from(*s) * sign;
            let days = i64::try_from(total_secs / 86_400).map_err(|_| datetime_overflow_err())?;
            let rem_secs = total_secs % 86_400;
            Ok(SignedRangeDelta {
                months: 0,
                days,
                nanos: rem_secs * i128::from(NANOS_PER_SECOND),
            })
        }
        ScalarValue::DurationMillisecond(Some(ms)) => {
            let total_ms = i128::from(*ms) * sign;
            let days = i64::try_from(total_ms / i128::from(MILLIS_PER_DAY))
                .map_err(|_| datetime_overflow_err())?;
            let rem_ms = total_ms % i128::from(MILLIS_PER_DAY);
            Ok(SignedRangeDelta {
                months: 0,
                days,
                nanos: rem_ms * 1_000_000,
            })
        }
        ScalarValue::DurationMicrosecond(Some(us)) => {
            let total_us = i128::from(*us) * sign;
            let days = i64::try_from(total_us / i128::from(MICROS_PER_DAY))
                .map_err(|_| datetime_overflow_err())?;
            let rem_us = total_us % i128::from(MICROS_PER_DAY);
            Ok(SignedRangeDelta {
                months: 0,
                days,
                nanos: rem_us * i128::from(NANOS_PER_MICRO),
            })
        }
        ScalarValue::DurationNanosecond(Some(ns)) => {
            let total_ns = i128::from(*ns) * sign;
            let total_us = total_ns / 1_000;
            let sub_micro_ns = total_ns % 1_000;
            let days = i64::try_from(total_us / i128::from(MICROS_PER_DAY))
                .map_err(|_| datetime_overflow_err())?;
            let rem_us = total_us % i128::from(MICROS_PER_DAY);
            Ok(SignedRangeDelta {
                months: 0,
                days,
                nanos: rem_us * i128::from(NANOS_PER_MICRO) + sub_micro_ns,
            })
        }
        ScalarValue::Int32(Some(d)) => Ok(SignedRangeDelta {
            months: 0,
            days: i64::from(*d) * sign_i64,
            nanos: 0,
        }),
        other => exec_err!(
            "Unsupported RANGE window frame offset scalar in spark_temporal_range: {other:?}"
        ),
    }
}

fn add_timestamp_delta_ticks(
    eff_tz: &SparkTimeZone,
    ticks: i64,
    unit: TimeUnit,
    delta: SignedRangeDelta,
    cached_span: &mut Option<UtcSpan>,
) -> Result<i64> {
    if let Ok(months_i32) = i32::try_from(delta.months) {
        return eff_tz
            .add_interval_ticks_with_span(
                ticks,
                unit,
                months_i32,
                delta.days,
                delta.nanos,
                cached_span,
            )
            .ok_or_else(datetime_overflow_err);
    }
    add_timestamp_wide_months_ticks(eff_tz, ticks, unit, delta, cached_span)
}

/// Fallback for the single out-of-`i32` month delta `-(i32::MIN as i64)` (`2_147_483_648`).
fn add_timestamp_wide_months_ticks(
    eff_tz: &SparkTimeZone,
    ticks: i64,
    unit: TimeUnit,
    delta: SignedRangeDelta,
    cached_span: &mut Option<UtcSpan>,
) -> Result<i64> {
    let (mut civil, mut prev_offset_secs) = eff_tz
        .utc_to_local_civil_and_offset_with_span(ticks, unit, cached_span)
        .map_err(|_| datetime_overflow_err())?;
    let (my, mm, md) = add_months_civil(civil.year, civil.month, civil.day, delta.months)
        .ok_or_else(datetime_overflow_err)?;
    if delta.days != 0 {
        let mid_micros_of_sec = civil.nanosecond / 1_000;
        let mid_sub_micro_ns = civil.nanosecond % 1_000;
        if let Some(mid_local_micros) = civil_to_micros_i128(
            my,
            mm,
            md,
            civil.hour,
            civil.minute,
            civil.second,
            mid_micros_of_sec,
        ) && let Some(mid_utc_micros) =
            eff_tz.local_to_utc_micros_wide_i128(mid_local_micros, Some(prev_offset_secs), false)
            && let Ok(mid_utc_i64) = i64::try_from(mid_utc_micros)
            && let Ok((mut mid_civil, mid_offset_secs)) = eff_tz
                .utc_to_local_civil_and_offset_with_span(
                    mid_utc_i64,
                    TimeUnit::Microsecond,
                    cached_span,
                )
        {
            mid_civil.nanosecond =
                mid_civil.nanosecond - (mid_civil.nanosecond % 1_000) + mid_sub_micro_ns;
            civil = mid_civil;
            prev_offset_secs = mid_offset_secs;
        } else {
            civil.year = my;
            civil.month = mm;
            civil.day = md;
        }
    } else {
        civil.year = my;
        civil.month = mm;
        civil.day = md;
    }
    let (ny, nm, nd) = if delta.days != 0 {
        let base_days = days_from_civil_i128(civil.year, civil.month, civil.day)
            .and_then(|d| d.checked_add(i128::from(delta.days)))
            .ok_or_else(datetime_overflow_err)?;
        civil_from_days_i128(base_days).ok_or_else(datetime_overflow_err)?
    } else {
        (civil.year, civil.month, civil.day)
    };
    let micros_of_sec = civil.nanosecond / 1_000;
    let sub_micro_ns = i128::from(civil.nanosecond % 1_000);
    let new_local_micros = civil_to_micros_i128(
        ny,
        nm,
        nd,
        civil.hour,
        civil.minute,
        civil.second,
        micros_of_sec,
    )
    .ok_or_else(datetime_overflow_err)?;
    let utc_us = match unit {
        TimeUnit::Second | TimeUnit::Millisecond => eff_tz
            .local_to_utc_micros_wide_i128(new_local_micros, Some(prev_offset_secs), false)
            .ok_or_else(datetime_overflow_err)?,
        TimeUnit::Microsecond | TimeUnit::Nanosecond => eff_tz
            .local_to_utc_micros_i128_with_options(new_local_micros, Some(prev_offset_secs), false)
            .map(i128::from)
            .ok_or_else(datetime_overflow_err)?,
    };
    let total_nanos = utc_us
        .checked_mul(i128::from(NANOS_PER_MICRO))
        .and_then(|ns| ns.checked_add(sub_micro_ns))
        .and_then(|ns| ns.checked_add(delta.nanos))
        .ok_or_else(datetime_overflow_err)?;
    let scaled = match unit {
        TimeUnit::Second => total_nanos.div_euclid(i128::from(NANOS_PER_SECOND)),
        TimeUnit::Millisecond => {
            total_nanos.div_euclid(i128::from(NANOS_PER_SECOND / MILLIS_PER_SECOND))
        }
        TimeUnit::Microsecond => total_nanos.div_euclid(i128::from(NANOS_PER_MICRO)),
        TimeUnit::Nanosecond => total_nanos,
    };
    i64::try_from(scaled).map_err(|_| datetime_overflow_err())
}

fn add_date32_delta(days: i32, delta: SignedRangeDelta) -> Result<i32> {
    let mut d = days;
    if delta.months != 0 {
        d = date32_add_months(d, delta.months).ok_or_else(datetime_overflow_err)?;
    }
    let extra_days = i64::try_from(delta.nanos / i128::from(NANOS_PER_DAY))
        .map_err(|_| datetime_overflow_err())?;
    let total_days = delta
        .days
        .checked_add(extra_days)
        .ok_or_else(datetime_overflow_err)?;
    if total_days != 0 {
        d = date32_add_days(d, total_days).ok_or_else(datetime_overflow_err)?;
    }
    Ok(d)
}

fn add_date64_delta(ms: i64, delta: SignedRangeDelta) -> Result<i64> {
    let base_days = ms.div_euclid(MILLIS_PER_DAY);
    let sub_day_ms = ms.rem_euclid(MILLIS_PER_DAY);
    let days_after_months = if delta.months != 0 {
        let (y, m, d) = civil_from_days_wide(base_days).ok_or_else(datetime_overflow_err)?;
        let (ny, nm, nd) =
            add_months_civil(y, m, d, delta.months).ok_or_else(datetime_overflow_err)?;
        days_from_civil_i128(ny, nm, nd).ok_or_else(datetime_overflow_err)?
    } else {
        i128::from(base_days)
    };
    let delta_ms = i128::from(delta.days)
        .checked_mul(i128::from(MILLIS_PER_DAY))
        .and_then(|d| d.checked_add(delta.nanos / 1_000_000))
        .ok_or_else(datetime_overflow_err)?;
    let total_ms = days_after_months
        .checked_mul(i128::from(MILLIS_PER_DAY))
        .and_then(|d| d.checked_add(i128::from(sub_day_ms)))
        .and_then(|d| d.checked_add(delta_ms))
        .ok_or_else(datetime_overflow_err)?;
    i64::try_from(total_ms).map_err(|_| datetime_overflow_err())
}

#[derive(Clone, Copy, Debug)]
enum CompiledBound {
    Unbounded,
    CurrentRow,
    Offset(SignedRangeDelta),
}

fn compile_bound(
    bound: &WindowFrameBound,
    is_start: bool,
    is_descending: bool,
) -> Result<CompiledBound> {
    match bound {
        WindowFrameBound::Preceding(v) if v.is_null() => {
            if is_start {
                Ok(CompiledBound::Unbounded)
            } else {
                internal_err!("RANGE window frame end cannot be UNBOUNDED PRECEDING")
            }
        }
        WindowFrameBound::Following(v) if v.is_null() => {
            if is_start {
                internal_err!("RANGE window frame start cannot be UNBOUNDED FOLLOWING")
            } else {
                Ok(CompiledBound::Unbounded)
            }
        }
        WindowFrameBound::CurrentRow => Ok(CompiledBound::CurrentRow),
        WindowFrameBound::Preceding(v) => {
            let sign = if is_descending { 1 } else { -1 };
            Ok(CompiledBound::Offset(extract_signed_range_delta(v, sign)?))
        }
        WindowFrameBound::Following(v) => {
            let sign = if is_descending { -1 } else { 1 };
            Ok(CompiledBound::Offset(extract_signed_range_delta(v, sign)?))
        }
    }
}

/// Hint-narrowed partition-point finder over a sorted `non_null` slice where `pred` is
/// monotonically `true, ..., true, false, ..., false`.
///
/// Costs $O(1)$ comparisons when stationary or stepping narrowly, $O(\log \Delta)$ via galloping
/// on large forward jumps, and falls back to `partition_point` over `..hint - 1` whenever month-end
/// clamping or DST transitions make the shifted target move backward relative to `hint`.
#[inline]
fn find_partition_point_with_hint<T: Copy>(
    non_null: &[T],
    hint: usize,
    pred: impl Fn(T) -> bool,
) -> usize {
    if let Some(prev_idx) = hint.checked_sub(1)
        && let Some(&prev_val) = non_null.get(prev_idx)
        && !pred(prev_val)
    {
        return non_null
            .get(..prev_idx)
            .map_or(0, |prefix| prefix.partition_point(|&v| pred(v)));
    }
    let Some(&cur_val) = non_null.get(hint) else {
        return non_null.len();
    };
    if !pred(cur_val) {
        return hint;
    }
    let mut low_true = hint;
    let mut step = 1usize;
    loop {
        let probe = low_true.saturating_add(step);
        let Some(&probe_val) = non_null.get(probe) else {
            let search_start = low_true + 1;
            return search_start
                + non_null
                    .get(search_start..)
                    .map_or(0, |tail| tail.partition_point(|&v| pred(v)));
        };
        if !pred(probe_val) {
            let search_start = low_true + 1;
            return search_start
                + non_null
                    .get(search_start..probe)
                    .map_or(0, |mid| mid.partition_point(|&v| pred(v)));
        }
        low_true = probe;
        step = step.saturating_mul(2);
    }
}

fn compute_temporal_ranges<T: Copy + Ord>(
    values: &[T],
    order_array: &dyn Array,
    sort_options: SortOptions,
    start_bound: CompiledBound,
    end_bound: CompiledBound,
    mut apply_delta: impl FnMut(T, SignedRangeDelta) -> Result<T>,
) -> Result<Vec<Range<usize>>> {
    let n = values.len();
    let null_count = order_array.null_count();
    let is_descending = sort_options.descending;
    let (null_range, non_null_range) = if null_count == 0 {
        (0..0, 0..n)
    } else if null_count >= n {
        (0..n, 0..0)
    } else if sort_options.nulls_first {
        (0..null_count, null_count..n)
    } else {
        let split = n.saturating_sub(null_count);
        (split..n, 0..split)
    };

    let non_null_slice = values
        .get(non_null_range.clone())
        .ok_or_else(|| internal_datafusion_err!("RANGE window non-null slice out of bounds"))?;
    let lo = non_null_range.start;
    let mut start_hint = 0usize;
    let mut end_hint = 0usize;
    let mut ranges = Vec::with_capacity(n);

    for idx in 0..n {
        if order_array.is_null(idx) {
            let cur_start = match start_bound {
                CompiledBound::Unbounded => 0,
                CompiledBound::CurrentRow | CompiledBound::Offset(_) => null_range.start,
            };
            let cur_end = match end_bound {
                CompiledBound::Unbounded => n,
                CompiledBound::CurrentRow | CompiledBound::Offset(_) => null_range.end,
            };
            ranges.push(cur_start.min(cur_end)..cur_end);
            continue;
        }

        let cur_val = *values.get(idx).ok_or_else(|| {
            internal_datafusion_err!("RANGE window row index {idx} out of bounds ({n})")
        })?;

        let cur_start = match start_bound {
            CompiledBound::Unbounded => 0,
            CompiledBound::CurrentRow => {
                start_hint = find_partition_point_with_hint(non_null_slice, start_hint, |cand| {
                    if is_descending {
                        cand > cur_val
                    } else {
                        cand < cur_val
                    }
                });
                lo + start_hint
            }
            CompiledBound::Offset(delta) => {
                let target = apply_delta(cur_val, delta)?;
                start_hint = find_partition_point_with_hint(non_null_slice, start_hint, |cand| {
                    if is_descending {
                        cand > target
                    } else {
                        cand < target
                    }
                });
                lo + start_hint
            }
        };

        let cur_end = match end_bound {
            CompiledBound::Unbounded => n,
            CompiledBound::CurrentRow => {
                end_hint = find_partition_point_with_hint(non_null_slice, end_hint, |cand| {
                    if is_descending {
                        cand >= cur_val
                    } else {
                        cand <= cur_val
                    }
                });
                lo + end_hint
            }
            CompiledBound::Offset(delta) => {
                let target = apply_delta(cur_val, delta)?;
                end_hint = find_partition_point_with_hint(non_null_slice, end_hint, |cand| {
                    if is_descending {
                        cand >= target
                    } else {
                        cand <= target
                    }
                });
                lo + end_hint
            }
        };

        ranges.push(cur_start.min(cur_end)..cur_end);
    }

    Ok(ranges)
}

fn timestamp_ticks_slice(array: &dyn Array, unit: TimeUnit) -> Result<&[i64]> {
    match unit {
        TimeUnit::Second => array
            .as_primitive_opt::<TimestampSecondType>()
            .map(|a| a.values().as_ref()),
        TimeUnit::Millisecond => array
            .as_primitive_opt::<TimestampMillisecondType>()
            .map(|a| a.values().as_ref()),
        TimeUnit::Microsecond => array
            .as_primitive_opt::<TimestampMicrosecondType>()
            .map(|a| a.values().as_ref()),
        TimeUnit::Nanosecond => array
            .as_primitive_opt::<TimestampNanosecondType>()
            .map(|a| a.values().as_ref()),
    }
    .ok_or_else(|| internal_datafusion_err!("expected Timestamp({unit:?}) array"))
}

fn calculate_temporal_range_frames(
    raw_order_array: &ArrayRef,
    sort_options: SortOptions,
    start_bound: CompiledBound,
    end_bound: CompiledBound,
    spark_tz: SparkTimeZone,
) -> Result<Vec<Range<usize>>> {
    let leaf_dt = unwrap_dictionary_and_ree(raw_order_array.data_type()).clone();
    let order_array = if &leaf_dt != raw_order_array.data_type() {
        arrow_cast(raw_order_array.as_ref(), &leaf_dt)?
    } else {
        Arc::clone(raw_order_array)
    };

    match &leaf_dt {
        DataType::Timestamp(unit, tz_opt) => {
            let eff_tz = if tz_opt.is_some() {
                spark_tz
            } else {
                SparkTimeZone::FixedOffset(0)
            };
            let values = timestamp_ticks_slice(order_array.as_ref(), *unit)?;
            let mut cached_span: Option<UtcSpan> = None;
            compute_temporal_ranges(
                values,
                order_array.as_ref(),
                sort_options,
                start_bound,
                end_bound,
                |v, delta| add_timestamp_delta_ticks(&eff_tz, v, *unit, delta, &mut cached_span),
            )
        }
        DataType::Date32 => {
            let arr = order_array
                .as_primitive_opt::<Date32Type>()
                .ok_or_else(|| internal_datafusion_err!("expected Date32 array"))?;
            compute_temporal_ranges(
                arr.values(),
                order_array.as_ref(),
                sort_options,
                start_bound,
                end_bound,
                add_date32_delta,
            )
        }
        DataType::Date64 => {
            let arr = order_array
                .as_primitive_opt::<Date64Type>()
                .ok_or_else(|| internal_datafusion_err!("expected Date64 array"))?;
            compute_temporal_ranges(
                arr.values(),
                order_array.as_ref(),
                sort_options,
                start_bound,
                end_bound,
                add_date64_delta,
            )
        }
        other => {
            internal_err!("spark_temporal_range expected temporal ORDER BY column, got {other:?}")
        }
    }
}

fn slice_and_filter_values(
    values: &[ArrayRef],
    filter_mask: Option<&BooleanArray>,
    start: usize,
    len: usize,
) -> Result<Vec<ArrayRef>> {
    match filter_mask {
        None => Ok(values.iter().map(|v| v.slice(start, len)).collect()),
        Some(mask) => {
            let slice_mask = mask.slice(start, len);
            values
                .iter()
                .map(|v| {
                    let sliced = v.slice(start, len);
                    Ok(arrow_filter(sliced.as_ref(), &slice_mask)?)
                })
                .collect()
        }
    }
}

fn apply_accumulator_slice(
    accumulator: &mut dyn Accumulator,
    values: &[ArrayRef],
    filter_mask: Option<&BooleanArray>,
    start: usize,
    len: usize,
    retract: bool,
) -> Result<()> {
    let slice = slice_and_filter_values(values, filter_mask, start, len)?;
    if slice.first().is_none_or(|a| !a.is_empty()) {
        if retract {
            accumulator.retract_batch(&slice)?;
        } else {
            accumulator.update_batch(&slice)?;
        }
    }
    Ok(())
}

fn evaluate_aggregate_over_ranges(
    aggregate: &AggregateFunctionExpr,
    values: &[ArrayRef],
    ranges: &[Range<usize>],
    filter_mask: Option<&BooleanArray>,
) -> Result<ArrayRef> {
    if ranges.is_empty() {
        return Ok(new_empty_array(aggregate.field().data_type()));
    }
    let default_val = || aggregate.default_value(aggregate.field().data_type());
    let is_expanding = ranges.iter().all(|r| r.start == 0)
        && ranges
            .windows(2)
            .all(|w| matches!(w, [a, b] if a.end <= b.end));

    let mut results = Vec::with_capacity(ranges.len());
    let mut last_eval: Option<(Range<usize>, ScalarValue)> = None;

    if is_expanding {
        let mut accumulator = aggregate.create_accumulator()?;
        let mut last_end = 0usize;
        for cur_range in ranges {
            if cur_range.start == cur_range.end {
                results.push(default_val()?);
                continue;
            }
            if let Some((prev_r, prev_v)) = &last_eval
                && prev_r == cur_range
            {
                results.push(prev_v.clone());
                continue;
            }
            if cur_range.end > last_end {
                apply_accumulator_slice(
                    accumulator.as_mut(),
                    values,
                    filter_mask,
                    last_end,
                    cur_range.end - last_end,
                    false,
                )?;
                last_end = cur_range.end;
            }
            let val = accumulator.evaluate()?;
            last_eval = Some((cur_range.clone(), val.clone()));
            results.push(val);
        }
        return ScalarValue::iter_to_array(results);
    }

    if let Ok(mut accumulator) = aggregate.create_sliding_accumulator()
        && accumulator.supports_retract_batch()
    {
        let mut last_range = 0..0;
        for cur_range in ranges {
            if cur_range.start == cur_range.end {
                if !last_range.is_empty() {
                    accumulator = aggregate.create_sliding_accumulator()?;
                }
                last_range = 0..0;
                last_eval = None;
                results.push(default_val()?);
                continue;
            }
            if let Some((prev_r, prev_v)) = &last_eval
                && prev_r == cur_range
            {
                results.push(prev_v.clone());
                continue;
            }

            if last_range.is_empty()
                || cur_range.start < last_range.start
                || cur_range.end < last_range.end
                || cur_range.start >= last_range.end
            {
                // Empty prior frame, backward slide (month-end clamping / DST), or disjoint jump:
                // reset and rebuild in exact forward order for order-sensitive aggregates.
                if !last_range.is_empty() {
                    accumulator = aggregate.create_sliding_accumulator()?;
                }
                apply_accumulator_slice(
                    accumulator.as_mut(),
                    values,
                    filter_mask,
                    cur_range.start,
                    cur_range.end - cur_range.start,
                    false,
                )?;
            } else {
                if cur_range.start > last_range.start {
                    apply_accumulator_slice(
                        accumulator.as_mut(),
                        values,
                        filter_mask,
                        last_range.start,
                        cur_range.start - last_range.start,
                        true,
                    )?;
                }
                if cur_range.end > last_range.end {
                    apply_accumulator_slice(
                        accumulator.as_mut(),
                        values,
                        filter_mask,
                        last_range.end,
                        cur_range.end - last_range.end,
                        false,
                    )?;
                }
            }

            let val = accumulator.evaluate()?;
            last_range = cur_range.clone();
            last_eval = Some((cur_range.clone(), val.clone()));
            results.push(val);
        }
        return ScalarValue::iter_to_array(results);
    }

    // Fallback for non-retractable aggregates (`collect_list`, `collect_set`, `median`,
    // `percentile_cont`, `approx_percentile`, `count(distinct ...)`, `skewness`, `kurtosis`,
    // `try_sum`, PySpark aggregate UDFs): evaluate a fresh accumulator per distinct peer range.
    for cur_range in ranges {
        if cur_range.start == cur_range.end {
            results.push(default_val()?);
            continue;
        }
        if let Some((prev_r, prev_v)) = &last_eval
            && prev_r == cur_range
        {
            results.push(prev_v.clone());
            continue;
        }
        let mut acc = aggregate.create_accumulator()?;
        apply_accumulator_slice(
            acc.as_mut(),
            values,
            filter_mask,
            cur_range.start,
            cur_range.end - cur_range.start,
            false,
        )?;
        let val = acc.evaluate()?;
        last_eval = Some((cur_range.clone(), val.clone()));
        results.push(val);
    }
    ScalarValue::iter_to_array(results)
}
