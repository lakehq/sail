// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, PrimitiveArray, PrimitiveBuilder,
    new_empty_array, new_null_array,
};
use arrow::datatypes::{
    DataType, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType,
    DurationSecondType, Field, FieldRef, IntervalDayTimeType, IntervalMonthDayNanoType,
    IntervalUnit, IntervalYearMonthType, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};

use crate::scalar::datetime::utils::exec::scalar_string_value;

const MICROS_PER_DAY_I128: i128 = 86_400_000_000;

/// Spark's addition/subtraction of an interval to/from a `TIMESTAMP_LTZ` or `TIMESTAMP_NTZ`
/// across all 4 Arrow `TimeUnit`s (`Second`, `Millisecond`, `Microsecond`, `Nanosecond`) and
/// all Arrow `Duration` / `Interval` representations.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimestampAddInterval {
    null_on_error: bool,
    signature: Signature,
}

impl Default for TimestampAddInterval {
    fn default() -> Self {
        Self::new()
    }
}

impl TimestampAddInterval {
    pub fn new() -> Self {
        Self {
            null_on_error: false,
            signature: Signature::any(4, Volatility::Immutable),
        }
    }

    pub fn try_variant() -> Self {
        Self {
            null_on_error: true,
            ..Self::new()
        }
    }

    pub fn null_on_error(&self) -> bool {
        self.null_on_error
    }
}

#[derive(Clone, Copy)]
struct ParsedIntervalStep {
    months: i32,
    days: i64,
    sub_day_nanos: i128,
}

impl ParsedIntervalStep {
    fn negated(self) -> Option<Self> {
        Some(Self {
            months: self.months.checked_neg()?,
            days: self.days.checked_neg()?,
            sub_day_nanos: self.sub_day_nanos.checked_neg()?,
        })
    }
}

fn canonical_output_timestamp_type(dt: &DataType) -> Result<(TimeUnit, Option<Arc<str>>)> {
    match unwrap_dictionary_and_ree(dt) {
        DataType::Timestamp(unit, Some(_)) => Ok((*unit, Some(Arc::from("UTC")))),
        DataType::Timestamp(unit, None) => Ok((*unit, None)),
        other => exec_err!("`spark_timestamp_add_interval` expects a TIMESTAMP, got {other:?}"),
    }
}

fn unpack_if_encoded(array: &ArrayRef) -> Result<ArrayRef> {
    let leaf = unwrap_dictionary_and_ree(array.data_type()).clone();
    if &leaf != array.data_type() {
        Ok(arrow::compute::cast(array.as_ref(), &leaf)?)
    } else {
        Ok(Arc::clone(array))
    }
}

fn split_duration_nanos(total_nanos: i128, preserve_sub_micro: bool) -> ParsedIntervalStep {
    let total_micros = total_nanos / 1_000;
    let sub_micro_nanos = if preserve_sub_micro {
        total_nanos % 1_000
    } else {
        0
    };
    let days = (total_micros / MICROS_PER_DAY_I128) as i64;
    let rem_micros = total_micros % MICROS_PER_DAY_I128;
    ParsedIntervalStep {
        months: 0,
        days,
        sub_day_nanos: rem_micros * 1_000 + sub_micro_nanos,
    }
}

fn decode_interval_at(
    intervals: &ArrayRef,
    idx: usize,
    preserve_sub_micro: bool,
) -> Result<Option<ParsedIntervalStep>> {
    if intervals.is_null(idx) {
        return Ok(None);
    }
    let step = match intervals.data_type() {
        DataType::Duration(TimeUnit::Second) => {
            let a = intervals
                .as_primitive_opt::<DurationSecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Duration(Second)"))?;
            split_duration_nanos(i128::from(a.value(idx)) * 1_000_000_000, preserve_sub_micro)
        }
        DataType::Duration(TimeUnit::Millisecond) => {
            let a = intervals
                .as_primitive_opt::<DurationMillisecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Duration(Millisecond)"))?;
            split_duration_nanos(i128::from(a.value(idx)) * 1_000_000, preserve_sub_micro)
        }
        DataType::Duration(TimeUnit::Microsecond) => {
            let a = intervals
                .as_primitive_opt::<DurationMicrosecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Duration(Microsecond)"))?;
            split_duration_nanos(i128::from(a.value(idx)) * 1_000, preserve_sub_micro)
        }
        DataType::Duration(TimeUnit::Nanosecond) => {
            let a = intervals
                .as_primitive_opt::<DurationNanosecondType>()
                .ok_or_else(|| exec_datafusion_err!("expected Duration(Nanosecond)"))?;
            split_duration_nanos(i128::from(a.value(idx)), preserve_sub_micro)
        }
        DataType::Interval(IntervalUnit::YearMonth) => {
            let a = intervals
                .as_primitive_opt::<IntervalYearMonthType>()
                .ok_or_else(|| exec_datafusion_err!("expected Interval(YearMonth)"))?;
            ParsedIntervalStep {
                months: a.value(idx),
                days: 0,
                sub_day_nanos: 0,
            }
        }
        DataType::Interval(IntervalUnit::DayTime) => {
            let a = intervals
                .as_primitive_opt::<IntervalDayTimeType>()
                .ok_or_else(|| exec_datafusion_err!("expected Interval(DayTime)"))?;
            let v = a.value(idx);
            let total_nanos =
                i128::from(v.days) * 86_400_000_000_000 + i128::from(v.milliseconds) * 1_000_000;
            split_duration_nanos(total_nanos, preserve_sub_micro)
        }
        DataType::Interval(IntervalUnit::MonthDayNano) => {
            let a = intervals
                .as_primitive_opt::<IntervalMonthDayNanoType>()
                .ok_or_else(|| exec_datafusion_err!("expected Interval(MonthDayNano)"))?;
            let v = a.value(idx);
            let sub_day_nanos = if preserve_sub_micro {
                i128::from(v.nanoseconds)
            } else {
                // Spark rounds sub-microsecond nanoseconds half away from zero on microsecond timestamps.
                let micros = v.nanoseconds / 1_000 + (v.nanoseconds % 1_000) / 500;
                i128::from(micros) * 1_000
            };
            ParsedIntervalStep {
                months: v.months,
                days: i64::from(v.days),
                sub_day_nanos,
            }
        }
        other => {
            return exec_err!("`spark_timestamp_add_interval` expects an interval, got {other}");
        }
    };
    Ok(Some(step))
}

fn eval_typed_unit<T>(
    ts_col: &ColumnarValue,
    iv_col: &ColumnarValue,
    unit: TimeUnit,
    out_tz: Option<Arc<str>>,
    effective_tz: &SparkTimeZone,
    negate: bool,
    null_on_error: bool,
    number_rows: usize,
) -> Result<ColumnarValue>
where
    T: ArrowPrimitiveType<Native = i64>,
{
    let preserve_sub_micro = unit == TimeUnit::Nanosecond;
    let apply_one = |ticks: i64, raw_step: ParsedIntervalStep| -> Result<Option<i64>> {
        let Some(step) = (if negate {
            raw_step.negated()
        } else {
            Some(raw_step)
        }) else {
            if null_on_error {
                return Ok(None);
            }
            return exec_err!(
                "[DATETIME_OVERFLOW] Overflow negating interval in TIMESTAMP arithmetic"
            );
        };
        match effective_tz.add_interval_ticks(
            ticks,
            unit,
            step.months,
            step.days,
            step.sub_day_nanos,
        ) {
            Some(res) => Ok(Some(res)),
            None if null_on_error => Ok(None),
            None => {
                exec_err!("[DATETIME_OVERFLOW] Overflow in TIMESTAMP interval arithmetic")
            }
        }
    };

    let finish_with_tz = |arr: PrimitiveArray<T>| -> ArrayRef {
        let (_, values, nulls) = arr.into_parts();
        match unit {
            TimeUnit::Second => Arc::new(
                PrimitiveArray::<TimestampSecondType>::new(values, nulls)
                    .with_timezone_opt(out_tz.clone()),
            ),
            TimeUnit::Millisecond => Arc::new(
                PrimitiveArray::<TimestampMillisecondType>::new(values, nulls)
                    .with_timezone_opt(out_tz.clone()),
            ),
            TimeUnit::Microsecond => Arc::new(
                PrimitiveArray::<TimestampMicrosecondType>::new(values, nulls)
                    .with_timezone_opt(out_tz.clone()),
            ),
            TimeUnit::Nanosecond => Arc::new(
                PrimitiveArray::<TimestampNanosecondType>::new(values, nulls)
                    .with_timezone_opt(out_tz.clone()),
            ),
        }
    };

    match (ts_col, iv_col) {
        (ColumnarValue::Scalar(ts_sv), ColumnarValue::Scalar(iv_sv)) => {
            let out_dt = DataType::Timestamp(unit, out_tz.clone());
            if ts_sv.is_null() || iv_sv.is_null() {
                return Ok(ColumnarValue::Scalar(ScalarValue::try_from(&out_dt)?));
            }
            let ts_arr = unpack_if_encoded(&ts_sv.to_array_of_size(1)?)?;
            let iv_arr = unpack_if_encoded(&iv_sv.to_array_of_size(1)?)?;
            let ts_prim = ts_arr
                .as_primitive_opt::<T>()
                .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
            let mut b = PrimitiveBuilder::<T>::with_capacity(1);
            if ts_prim.is_null(0) {
                b.append_null();
            } else if let Some(step) = decode_interval_at(&iv_arr, 0, preserve_sub_micro)? {
                b.append_option(apply_one(ts_prim.value(0), step)?);
            } else {
                b.append_null();
            }
            let built = finish_with_tz(b.finish());
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                built.as_ref(),
                0,
            )?))
        }
        (ColumnarValue::Array(ts_raw), ColumnarValue::Scalar(iv_sv)) => {
            let out_dt = DataType::Timestamp(unit, out_tz.clone());
            if ts_raw.is_empty() {
                return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
            }
            if iv_sv.is_null() || ts_raw.null_count() == ts_raw.len() {
                return Ok(ColumnarValue::Array(new_null_array(&out_dt, ts_raw.len())));
            }
            let ts_arr = unpack_if_encoded(ts_raw)?;
            let iv_arr = unpack_if_encoded(&iv_sv.to_array_of_size(1)?)?;
            let Some(step) = decode_interval_at(&iv_arr, 0, preserve_sub_micro)? else {
                return Ok(ColumnarValue::Array(new_null_array(&out_dt, ts_arr.len())));
            };
            let ts_prim = ts_arr
                .as_primitive_opt::<T>()
                .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
            let mut b = PrimitiveBuilder::<T>::with_capacity(ts_prim.len());
            for i in 0..ts_prim.len() {
                if ts_prim.is_null(i) {
                    b.append_null();
                } else {
                    b.append_option(apply_one(ts_prim.value(i), step)?);
                }
            }
            Ok(ColumnarValue::Array(finish_with_tz(b.finish())))
        }
        (ColumnarValue::Scalar(ts_sv), ColumnarValue::Array(iv_raw)) => {
            let out_dt = DataType::Timestamp(unit, out_tz.clone());
            if iv_raw.is_empty() {
                return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
            }
            if ts_sv.is_null() || iv_raw.null_count() == iv_raw.len() {
                return Ok(ColumnarValue::Array(new_null_array(&out_dt, iv_raw.len())));
            }
            let ts_arr = unpack_if_encoded(&ts_sv.to_array_of_size(1)?)?;
            let ts_prim = ts_arr
                .as_primitive_opt::<T>()
                .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
            if ts_prim.is_null(0) {
                return Ok(ColumnarValue::Array(new_null_array(&out_dt, iv_raw.len())));
            }
            let ticks = ts_prim.value(0);
            let iv_arr = unpack_if_encoded(iv_raw)?;
            let mut b = PrimitiveBuilder::<T>::with_capacity(iv_arr.len());
            for i in 0..iv_arr.len() {
                if let Some(step) = decode_interval_at(&iv_arr, i, preserve_sub_micro)? {
                    b.append_option(apply_one(ticks, step)?);
                } else {
                    b.append_null();
                }
            }
            Ok(ColumnarValue::Array(finish_with_tz(b.finish())))
        }
        _ => {
            let ts_arr = unpack_if_encoded(&ts_col.to_array(number_rows)?)?;
            let iv_arr = unpack_if_encoded(&iv_col.to_array(number_rows)?)?;
            if ts_arr.len() != iv_arr.len() {
                return exec_err!(
                    "`spark_timestamp_add_interval` array length mismatch: {} vs {}",
                    ts_arr.len(),
                    iv_arr.len()
                );
            }
            let out_dt = DataType::Timestamp(unit, out_tz.clone());
            if ts_arr.is_empty() {
                return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
            }
            if ts_arr.null_count() == ts_arr.len() || iv_arr.null_count() == iv_arr.len() {
                return Ok(ColumnarValue::Array(new_null_array(&out_dt, ts_arr.len())));
            }
            let ts_prim = ts_arr
                .as_primitive_opt::<T>()
                .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
            let mut b = PrimitiveBuilder::<T>::with_capacity(ts_prim.len());
            for i in 0..ts_prim.len() {
                if ts_prim.is_null(i) {
                    b.append_null();
                } else if let Some(step) = decode_interval_at(&iv_arr, i, preserve_sub_micro)? {
                    b.append_option(apply_one(ts_prim.value(i), step)?);
                } else {
                    b.append_null();
                }
            }
            Ok(ColumnarValue::Array(finish_with_tz(b.finish())))
        }
    }
}

impl ScalarUDFImpl for TimestampAddInterval {
    fn name(&self) -> &str {
        if self.null_on_error {
            "spark_try_timestamp_add_interval"
        } else {
            "spark_timestamp_add_interval"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let Some(first) = args.arg_fields.first() else {
            return exec_err!("`spark_timestamp_add_interval` requires 4 arguments, got 0");
        };
        let (unit, out_tz) = canonical_output_timestamp_type(first.data_type())?;
        let nullable = self.null_on_error
            || args
                .arg_fields
                .iter()
                .any(|field| field.is_nullable() || unpacked_values_nullable(field.data_type()));
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Timestamp(unit, out_tz),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let [timestamp, interval, zone, negate] = args.as_slice() else {
            return exec_err!(
                "`spark_timestamp_add_interval` requires 4 arguments, got {}",
                args.len()
            );
        };
        let (unit, out_tz) = canonical_output_timestamp_type(&timestamp.data_type())?;
        let negate = match negate {
            ColumnarValue::Scalar(ScalarValue::Boolean(Some(negate))) => *negate,
            other => {
                return exec_err!("invalid flag for `spark_timestamp_add_interval`: {other:?}");
            }
        };
        let effective_tz = if out_tz.is_some() {
            let zone_str = match zone {
                ColumnarValue::Scalar(sv) => scalar_string_value(sv)?.ok_or_else(|| {
                    exec_datafusion_err!("null time zone for `spark_timestamp_add_interval`")
                })?,
                other => {
                    return exec_err!(
                        "invalid time zone for `spark_timestamp_add_interval`: {other:?}"
                    );
                }
            };
            SparkTimeZone::parse(zone_str).map_err(|e| exec_datafusion_err!("{e}"))?
        } else {
            SparkTimeZone::FixedOffset(0)
        };

        match unit {
            TimeUnit::Second => eval_typed_unit::<TimestampSecondType>(
                timestamp,
                interval,
                unit,
                out_tz,
                &effective_tz,
                negate,
                self.null_on_error,
                number_rows,
            ),
            TimeUnit::Millisecond => eval_typed_unit::<TimestampMillisecondType>(
                timestamp,
                interval,
                unit,
                out_tz,
                &effective_tz,
                negate,
                self.null_on_error,
                number_rows,
            ),
            TimeUnit::Microsecond => eval_typed_unit::<TimestampMicrosecondType>(
                timestamp,
                interval,
                unit,
                out_tz,
                &effective_tz,
                negate,
                self.null_on_error,
                number_rows,
            ),
            TimeUnit::Nanosecond => eval_typed_unit::<TimestampNanosecondType>(
                timestamp,
                interval,
                unit,
                out_tz,
                &effective_tz,
                negate,
                self.null_on_error,
                number_rows,
            ),
        }
    }
}
