// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, Date32Builder, Date64Builder, PrimitiveArray,
    PrimitiveBuilder, new_empty_array, new_null_array,
};
use arrow::datatypes::{
    DataType, Date32Type, Date64Type, Field, FieldRef, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, internal_err, plan_err};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::preimage::PreimageResult;
use datafusion_expr::simplify::SimplifyContext;
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    ColumnarValue, Documentation, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl,
    Signature, Volatility,
};
use datafusion_functions::datetime::date_trunc::DateTruncFunc;
use sail_common::datetime::calendar::{civil_from_days_wide, days_from_civil};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::session::time_zone::session_spark_time_zone;

use crate::scalar::datetime::convert_tz::is_offset_stable_36h;
use crate::scalar::datetime::utils::exec::{StringColumnAccessor, scalar_string_value};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TruncLevel {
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

impl TruncLevel {
    fn parse(raw: &str) -> Option<Self> {
        match raw.to_ascii_lowercase().as_str() {
            "microsecond" => Some(Self::Microsecond),
            "millisecond" => Some(Self::Millisecond),
            "second" => Some(Self::Second),
            "minute" => Some(Self::Minute),
            "hour" => Some(Self::Hour),
            "day" | "dd" => Some(Self::Day),
            "week" => Some(Self::Week),
            "month" | "mon" | "mm" => Some(Self::Month),
            "quarter" => Some(Self::Quarter),
            "year" | "yyyy" | "yy" => Some(Self::Year),
            _ => None,
        }
    }

    fn is_valid_for_date(self) -> bool {
        matches!(self, Self::Week | Self::Month | Self::Quarter | Self::Year)
    }
}

fn trunc_date_days(days: i64, level: TruncLevel) -> Option<i64> {
    match level {
        TruncLevel::Week => {
            // `1970-01-01` (`days = 0`) was a Thursday (`num_days_from_monday = 3`).
            let dow_mon0 = (days + 3).rem_euclid(7);
            days.checked_sub(dow_mon0)
        }
        TruncLevel::Month => {
            let (y, m, _) = civil_from_days_wide(days)?;
            days_from_civil(y, m, 1)
        }
        TruncLevel::Quarter => {
            let (y, m, _) = civil_from_days_wide(days)?;
            let q_month = ((m - 1) / 3) * 3 + 1;
            days_from_civil(y, q_month, 1)
        }
        TruncLevel::Year => {
            let (y, _, _) = civil_from_days_wide(days)?;
            days_from_civil(y, 1, 1)
        }
        TruncLevel::Day => Some(days),
        _ => None,
    }
}

fn next_date_boundary_days(truncated_days: i64, level: TruncLevel) -> Option<i64> {
    match level {
        TruncLevel::Day => truncated_days.checked_add(1),
        TruncLevel::Week => truncated_days.checked_add(7),
        TruncLevel::Month => {
            let (y, m, _) = civil_from_days_wide(truncated_days)?;
            let (ny, nm) = if m == 12 {
                (y.checked_add(1)?, 1)
            } else {
                (y, m + 1)
            };
            days_from_civil(ny, nm, 1)
        }
        TruncLevel::Quarter => {
            let (y, m, _) = civil_from_days_wide(truncated_days)?;
            let (ny, nm) = if m >= 10 {
                (y.checked_add(1)?, m + 3 - 12)
            } else {
                (y, m + 3)
            };
            days_from_civil(ny, nm, 1)
        }
        TruncLevel::Year => {
            let (y, _, _) = civil_from_days_wide(truncated_days)?;
            days_from_civil(y.checked_add(1)?, 1, 1)
        }
        _ => None,
    }
}

fn truncate_timestamp_ticks(
    ticks: i64,
    unit: TimeUnit,
    level: TruncLevel,
    spark_tz: &SparkTimeZone,
) -> Option<i64> {
    let ticks_per_sec: i128 = match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    };

    // Sub-minute levels are timezone-independent in Spark (`DateTimeUtils.truncTimestamp`).
    match level {
        TruncLevel::Microsecond => {
            return match unit {
                TimeUnit::Nanosecond => ticks.checked_sub(ticks.rem_euclid(1_000)),
                _ => Some(ticks),
            };
        }
        TruncLevel::Millisecond => {
            return match unit {
                TimeUnit::Nanosecond => ticks.checked_sub(ticks.rem_euclid(1_000_000)),
                TimeUnit::Microsecond => ticks.checked_sub(ticks.rem_euclid(1_000)),
                _ => Some(ticks),
            };
        }
        TruncLevel::Second => {
            return match unit {
                TimeUnit::Nanosecond => ticks.checked_sub(ticks.rem_euclid(1_000_000_000)),
                TimeUnit::Microsecond => ticks.checked_sub(ticks.rem_euclid(1_000_000)),
                TimeUnit::Millisecond => ticks.checked_sub(ticks.rem_euclid(1_000)),
                TimeUnit::Second => Some(ticks),
            };
        }
        _ => {}
    }

    let orig_offset_secs = spark_tz.offset_secs_at_utc_ticks(ticks, unit);
    let offset_ticks = i128::from(orig_offset_secs) * ticks_per_sec;
    let local_ticks = i128::from(ticks) + offset_ticks;
    let ticks_per_min = 60 * ticks_per_sec;
    let ticks_per_hour = 3_600 * ticks_per_sec;
    let ticks_per_day = 86_400 * ticks_per_sec;

    let truncated_local_ticks: i128 = match level {
        TruncLevel::Minute => local_ticks - local_ticks.rem_euclid(ticks_per_min),
        TruncLevel::Hour => local_ticks - local_ticks.rem_euclid(ticks_per_hour),
        TruncLevel::Day => local_ticks - local_ticks.rem_euclid(ticks_per_day),
        TruncLevel::Week | TruncLevel::Month | TruncLevel::Quarter | TruncLevel::Year => {
            let local_days = i64::try_from(local_ticks.div_euclid(ticks_per_day)).ok()?;
            let trunc_days = trunc_date_days(local_days, level)?;
            i128::from(trunc_days) * ticks_per_day
        }
        TruncLevel::Microsecond | TruncLevel::Millisecond | TruncLevel::Second => return None,
    };

    if let Ok(cand_i64) = i64::try_from(truncated_local_ticks - offset_ticks)
        && (spark_tz.is_fixed_offset()
            || spark_tz.offset_secs_at_utc_ticks(cand_i64, unit) == orig_offset_secs)
    {
        return Some(cand_i64);
    }

    // DST transition crossed between `ticks` and `truncated_local_ticks`.
    match level {
        TruncLevel::Day
        | TruncLevel::Week
        | TruncLevel::Month
        | TruncLevel::Quarter
        | TruncLevel::Year => {
            let trunc_days = i32::try_from(truncated_local_ticks.div_euclid(ticks_per_day)).ok()?;
            spark_tz.days_to_utc_ticks(trunc_days, unit)
        }
        TruncLevel::Minute | TruncLevel::Hour => {
            let local_micros = match unit {
                TimeUnit::Second => truncated_local_ticks * 1_000_000,
                TimeUnit::Millisecond => truncated_local_ticks * 1_000,
                TimeUnit::Microsecond => truncated_local_ticks,
                TimeUnit::Nanosecond => truncated_local_ticks.div_euclid(1_000),
            };
            let utc_us = spark_tz.local_to_utc_micros_i128(local_micros)?;
            match unit {
                TimeUnit::Second => Some(utc_us.div_euclid(1_000_000)),
                TimeUnit::Millisecond => Some(utc_us.div_euclid(1_000)),
                TimeUnit::Microsecond => Some(utc_us),
                TimeUnit::Nanosecond => utc_us.checked_mul(1_000),
            }
        }
        _ => None,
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

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DateTrunc {
    timezone: Option<Arc<str>>,
    inner: DateTruncFunc,
    signature: Signature,
}

impl Default for DateTrunc {
    fn default() -> Self {
        Self::new()
    }
}

impl DateTrunc {
    pub fn new() -> Self {
        Self {
            timezone: None,
            inner: DateTruncFunc::new(),
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn with_timezone(mut self, timezone: Option<Arc<str>>) -> Self {
        self.timezone = timezone;
        self
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }

    pub fn timezone_arc(&self) -> Option<&Arc<str>> {
        self.timezone.as_ref()
    }

    fn resolve_spark_tz(&self, config: &ConfigOptions) -> Result<SparkTimeZone> {
        match &self.timezone {
            Some(tz) => SparkTimeZone::parse(tz).map_err(|e| exec_datafusion_err!("{e}")),
            None => Ok(session_spark_time_zone(config)),
        }
    }
}

fn canonical_trunc_data_type(dt: &DataType) -> Option<DataType> {
    match unwrap_dictionary_and_ree(dt) {
        DataType::Timestamp(unit, Some(_)) => {
            Some(DataType::Timestamp(*unit, Some(Arc::from("UTC"))))
        }
        DataType::Timestamp(unit, None) => Some(DataType::Timestamp(*unit, None)),
        DataType::Date32 => Some(DataType::Date32),
        DataType::Date64 => Some(DataType::Date64),
        DataType::Null => Some(DataType::Timestamp(
            TimeUnit::Microsecond,
            Some(Arc::from("UTC")),
        )),
        _ => None,
    }
}

fn finish_timestamp_trunc_builder<T>(
    mut b: PrimitiveBuilder<T>,
    unit: TimeUnit,
    out_tz: Option<Arc<str>>,
) -> ArrayRef
where
    T: ArrowPrimitiveType<Native = i64>,
{
    let (_, values, nulls) = b.finish().into_parts();
    match unit {
        TimeUnit::Second => Arc::new(
            PrimitiveArray::<TimestampSecondType>::new(values, nulls).with_timezone_opt(out_tz),
        ),
        TimeUnit::Millisecond => Arc::new(
            PrimitiveArray::<TimestampMillisecondType>::new(values, nulls)
                .with_timezone_opt(out_tz),
        ),
        TimeUnit::Microsecond => Arc::new(
            PrimitiveArray::<TimestampMicrosecondType>::new(values, nulls)
                .with_timezone_opt(out_tz),
        ),
        TimeUnit::Nanosecond => Arc::new(
            PrimitiveArray::<TimestampNanosecondType>::new(values, nulls).with_timezone_opt(out_tz),
        ),
    }
}

fn eval_timestamp_trunc_array<T>(
    arr: &ArrayRef,
    unit: TimeUnit,
    level: TruncLevel,
    spark_tz: &SparkTimeZone,
    out_tz: Option<Arc<str>>,
) -> Result<ArrayRef>
where
    T: ArrowPrimitiveType<Native = i64>,
{
    let a: &PrimitiveArray<T> = arr
        .as_primitive_opt()
        .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
    let mut b = PrimitiveBuilder::<T>::with_capacity(a.len());
    for i in 0..a.len() {
        if a.is_null(i) {
            b.append_null();
        } else {
            let truncated = truncate_timestamp_ticks(a.value(i), unit, level, spark_tz)
                .ok_or_else(|| {
                    exec_datafusion_err!(
                        "[DATETIME_OVERFLOW] Timestamp {} out of range in date_trunc",
                        a.value(i)
                    )
                })?;
            b.append_value(truncated);
        }
    }
    Ok(finish_timestamp_trunc_builder(b, unit, out_tz))
}

fn eval_timestamp_trunc_array_dynamic<T>(
    arr: &ArrayRef,
    unit: TimeUnit,
    part_acc: &StringColumnAccessor<'_>,
    spark_tz: &SparkTimeZone,
    out_tz: Option<Arc<str>>,
) -> Result<ArrayRef>
where
    T: ArrowPrimitiveType<Native = i64>,
{
    let a: &PrimitiveArray<T> = arr
        .as_primitive_opt()
        .ok_or_else(|| exec_datafusion_err!("expected Timestamp array"))?;
    let mut b = PrimitiveBuilder::<T>::with_capacity(a.len());
    for i in 0..a.len() {
        let Some(level) = part_acc.value_at(i).and_then(TruncLevel::parse) else {
            b.append_null();
            continue;
        };
        if a.is_null(i) {
            b.append_null();
        } else {
            let truncated = truncate_timestamp_ticks(a.value(i), unit, level, spark_tz)
                .ok_or_else(|| {
                    exec_datafusion_err!(
                        "[DATETIME_OVERFLOW] Timestamp {} out of range in date_trunc",
                        a.value(i)
                    )
                })?;
            b.append_value(truncated);
        }
    }
    Ok(finish_timestamp_trunc_builder(b, unit, out_tz))
}

impl ScalarUDFImpl for DateTrunc {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [part_dt, val_dt] = arg_types else {
            return plan_err!(
                "date_trunc function requires 2 arguments, got {}",
                arg_types.len()
            );
        };
        let part_coerced = match unwrap_dictionary_and_ree(part_dt) {
            DataType::Null => DataType::Utf8,
            dt if dt.is_string() => part_dt.clone(),
            _ => {
                return plan_err!(
                    "The granularity argument of date_trunc must be a string, got {part_dt}"
                );
            }
        };
        let val_coerced = match unwrap_dictionary_and_ree(val_dt) {
            DataType::Date32 | DataType::Date64 | DataType::Timestamp(_, None) => val_dt.clone(),
            DataType::Timestamp(unit, Some(_)) => match val_dt {
                DataType::Timestamp(_, _) => DataType::Timestamp(*unit, Some(Arc::from("UTC"))),
                _ => val_dt.clone(),
            },
            DataType::Null => DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
            dt if dt.is_string() => {
                DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
            }
            _ => {
                return plan_err!(
                    "The temporal argument of date_trunc must be a date or timestamp, got {val_dt}"
                );
            }
        };
        Ok(vec![part_coerced, val_coerced])
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `TruncInstant.nullable = true`, unconditional.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        if let Some(val_field) = args.arg_fields.get(1)
            && let Some(out_dt) = canonical_trunc_data_type(val_field.data_type())
        {
            return Ok(Arc::new(Field::new(self.name(), out_dt, true)));
        }
        let field = self.inner.return_field_from_args(args)?;
        Ok(Arc::new(field.as_ref().clone().with_nullable(true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [part_arg, value] = args.args.as_slice() else {
            return self.inner.invoke_with_args(args);
        };
        let Some(out_dt) = canonical_trunc_data_type(&value.data_type()) else {
            return self.inner.invoke_with_args(args);
        };
        if let ColumnarValue::Array(part_arr) = part_arg {
            let rows = args.number_rows;
            if rows == 0 || part_arr.is_empty() {
                return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
            }
            let part_acc = StringColumnAccessor::try_new(part_arr.as_ref())?;
            let raw_arr = value.to_array(rows)?;
            let arr = unpack_if_encoded(&raw_arr)?;
            let out_arr: ArrayRef = match arr.data_type() {
                DataType::Null => new_null_array(&out_dt, arr.len()),
                DataType::Date32 => {
                    let a = arr
                        .as_primitive_opt::<Date32Type>()
                        .ok_or_else(|| exec_datafusion_err!("expected Date32"))?;
                    let mut b = Date32Builder::with_capacity(a.len());
                    for i in 0..a.len() {
                        let Some(level) = part_acc
                            .value_at(i)
                            .and_then(TruncLevel::parse)
                            .filter(|l| l.is_valid_for_date())
                        else {
                            b.append_null();
                            continue;
                        };
                        if a.is_null(i) {
                            b.append_null();
                        } else if let Some(td) = trunc_date_days(i64::from(a.value(i)), level)
                            .and_then(|d| i32::try_from(d).ok())
                        {
                            b.append_value(td);
                        } else {
                            return Err(exec_datafusion_err!(
                                "[DATETIME_OVERFLOW] Date32 {} out of range in trunc",
                                a.value(i)
                            ));
                        }
                    }
                    Arc::new(b.finish())
                }
                DataType::Date64 => {
                    let a = arr
                        .as_primitive_opt::<Date64Type>()
                        .ok_or_else(|| exec_datafusion_err!("expected Date64"))?;
                    let mut b = Date64Builder::with_capacity(a.len());
                    for i in 0..a.len() {
                        let Some(level) = part_acc
                            .value_at(i)
                            .and_then(TruncLevel::parse)
                            .filter(|l| l.is_valid_for_date())
                        else {
                            b.append_null();
                            continue;
                        };
                        if a.is_null(i) {
                            b.append_null();
                        } else {
                            let days = a.value(i).div_euclid(86_400_000);
                            let td = trunc_date_days(days, level)
                                .and_then(|d| d.checked_mul(86_400_000))
                                .ok_or_else(|| {
                                    exec_datafusion_err!(
                                        "[DATETIME_OVERFLOW] Date64 {} out of range in trunc",
                                        a.value(i)
                                    )
                                })?;
                            b.append_value(td);
                        }
                    }
                    Arc::new(b.finish())
                }
                DataType::Timestamp(unit, tz_opt) => {
                    let has_active_row = (0..arr.len()).any(|i| {
                        !arr.is_null(i)
                            && part_acc.value_at(i).and_then(TruncLevel::parse).is_some()
                    });
                    if !has_active_row {
                        return Ok(ColumnarValue::Array(new_null_array(&out_dt, arr.len())));
                    }
                    let (spark_tz, out_tz) = if tz_opt.is_some() {
                        (
                            self.resolve_spark_tz(&args.config_options)?,
                            Some(Arc::from("UTC")),
                        )
                    } else {
                        (SparkTimeZone::FixedOffset(0), None)
                    };
                    match unit {
                        TimeUnit::Second => {
                            eval_timestamp_trunc_array_dynamic::<TimestampSecondType>(
                                &arr, *unit, &part_acc, &spark_tz, out_tz,
                            )?
                        }
                        TimeUnit::Millisecond => {
                            eval_timestamp_trunc_array_dynamic::<TimestampMillisecondType>(
                                &arr, *unit, &part_acc, &spark_tz, out_tz,
                            )?
                        }
                        TimeUnit::Microsecond => {
                            eval_timestamp_trunc_array_dynamic::<TimestampMicrosecondType>(
                                &arr, *unit, &part_acc, &spark_tz, out_tz,
                            )?
                        }
                        TimeUnit::Nanosecond => {
                            eval_timestamp_trunc_array_dynamic::<TimestampNanosecondType>(
                                &arr, *unit, &part_acc, &spark_tz, out_tz,
                            )?
                        }
                    }
                }
                _ => return self.inner.invoke_with_args(args),
            };
            return Ok(ColumnarValue::Array(out_arr));
        }

        let ColumnarValue::Scalar(part_sv) = part_arg else {
            return self.inner.invoke_with_args(args);
        };
        let is_scalar = matches!(value, ColumnarValue::Scalar(_));
        let null_result = || -> Result<ColumnarValue> {
            if is_scalar {
                Ok(ColumnarValue::Scalar(ScalarValue::try_from(&out_dt)?))
            } else if args.number_rows == 0 {
                Ok(ColumnarValue::Array(new_empty_array(&out_dt)))
            } else {
                Ok(ColumnarValue::Array(new_null_array(
                    &out_dt,
                    args.number_rows,
                )))
            }
        };

        let Some(part_str) = scalar_string_value(part_sv)? else {
            return null_result();
        };
        let Some(level) = TruncLevel::parse(part_str) else {
            return null_result();
        };

        let rows = if is_scalar { 1 } else { args.number_rows };
        let raw_arr = value.to_array(rows)?;
        if raw_arr.is_empty() {
            return Ok(ColumnarValue::Array(new_empty_array(&out_dt)));
        }
        let arr = unpack_if_encoded(&raw_arr)?;

        let out_arr: ArrayRef = match arr.data_type() {
            DataType::Null => new_null_array(&out_dt, arr.len()),
            DataType::Date32 => {
                if !level.is_valid_for_date() {
                    return null_result();
                }
                let a = arr
                    .as_primitive_opt::<Date32Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date32"))?;
                let mut b = Date32Builder::with_capacity(a.len());
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null();
                    } else if let Some(td) = trunc_date_days(i64::from(a.value(i)), level)
                        .and_then(|d| i32::try_from(d).ok())
                    {
                        b.append_value(td);
                    } else {
                        return exec_datafusion_err!(
                            "[DATETIME_OVERFLOW] Date32 {} out of range in trunc",
                            a.value(i)
                        )
                        .into_err();
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Date64 => {
                if !level.is_valid_for_date() {
                    return null_result();
                }
                let a = arr
                    .as_primitive_opt::<Date64Type>()
                    .ok_or_else(|| exec_datafusion_err!("expected Date64"))?;
                let mut b = Date64Builder::with_capacity(a.len());
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null();
                    } else {
                        let days = a.value(i).div_euclid(86_400_000);
                        let td = trunc_date_days(days, level)
                            .and_then(|d| d.checked_mul(86_400_000))
                            .ok_or_else(|| {
                                exec_datafusion_err!(
                                    "[DATETIME_OVERFLOW] Date64 {} out of range in trunc",
                                    a.value(i)
                                )
                            })?;
                        b.append_value(td);
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Timestamp(unit, tz_opt) => {
                let (spark_tz, out_tz) = if tz_opt.is_some() {
                    (
                        self.resolve_spark_tz(&args.config_options)?,
                        Some(Arc::from("UTC")),
                    )
                } else {
                    (SparkTimeZone::FixedOffset(0), None)
                };
                match unit {
                    TimeUnit::Second => eval_timestamp_trunc_array::<TimestampSecondType>(
                        &arr, *unit, level, &spark_tz, out_tz,
                    )?,
                    TimeUnit::Millisecond => {
                        eval_timestamp_trunc_array::<TimestampMillisecondType>(
                            &arr, *unit, level, &spark_tz, out_tz,
                        )?
                    }
                    TimeUnit::Microsecond => {
                        eval_timestamp_trunc_array::<TimestampMicrosecondType>(
                            &arr, *unit, level, &spark_tz, out_tz,
                        )?
                    }
                    TimeUnit::Nanosecond => eval_timestamp_trunc_array::<TimestampNanosecondType>(
                        &arr, *unit, level, &spark_tz, out_tz,
                    )?,
                }
            }
            _ => return self.inner.invoke_with_args(args),
        };

        if is_scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                out_arr.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(out_arr))
        }
    }

    fn aliases(&self) -> &[String] {
        self.inner.aliases()
    }

    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval> {
        let [_, timestamp] = input else {
            return internal_err!("date_trunc expects two arguments");
        };
        let out_dt = canonical_trunc_data_type(&timestamp.data_type())
            .unwrap_or_else(|| timestamp.data_type());
        Interval::make_unbounded(&out_dt)
    }

    fn output_ordering(&self, input: &[ExprProperties]) -> Result<SortProperties> {
        let [granularity, value] = input else {
            return Ok(SortProperties::Unordered);
        };
        if matches!(granularity.sort_properties, SortProperties::Singleton) {
            Ok(value.sort_properties)
        } else {
            Ok(SortProperties::Unordered)
        }
    }

    fn preimage(
        &self,
        args: &[Expr],
        lit_expr: &Expr,
        info: &SimplifyContext,
    ) -> Result<PreimageResult> {
        let [Expr::Literal(part_sv, _), value_expr] = args else {
            return Ok(PreimageResult::None);
        };
        let Ok(Some(part_str)) = scalar_string_value(part_sv) else {
            return Ok(PreimageResult::None);
        };
        let Some(level) = TruncLevel::parse(part_str) else {
            return Ok(PreimageResult::None);
        };
        let Expr::Literal(lit_val, _) = lit_expr else {
            return Ok(PreimageResult::None);
        };
        if lit_val.is_null() {
            return Ok(PreimageResult::None);
        }

        let val_dt = info.get_data_type(value_expr)?;
        match &val_dt {
            DataType::Date32 => {
                if !level.is_valid_for_date() {
                    return Ok(PreimageResult::None);
                }
                let ScalarValue::Date32(Some(target_d)) = lit_val else {
                    return Ok(PreimageResult::None);
                };
                let target_days = i64::from(*target_d);
                if trunc_date_days(target_days, level) != Some(target_days) {
                    return Ok(PreimageResult::None);
                }
                let Some(next_days) = next_date_boundary_days(target_days, level) else {
                    return Ok(PreimageResult::None);
                };
                let Ok(hi) = i32::try_from(next_days) else {
                    return Ok(PreimageResult::None);
                };
                if *target_d >= hi {
                    return Ok(PreimageResult::None);
                }
                Ok(PreimageResult::Range {
                    expr: value_expr.clone(),
                    interval: Box::new(Interval::try_new(
                        ScalarValue::Date32(Some(*target_d)),
                        ScalarValue::Date32(Some(hi)),
                    )?),
                })
            }
            DataType::Timestamp(unit, tz_opt) => {
                let target_ticks = match lit_val {
                    ScalarValue::TimestampSecond(Some(v), _)
                    | ScalarValue::TimestampMillisecond(Some(v), _)
                    | ScalarValue::TimestampMicrosecond(Some(v), _)
                    | ScalarValue::TimestampNanosecond(Some(v), _) => *v,
                    _ => return Ok(PreimageResult::None),
                };
                let spark_tz = if tz_opt.is_some() {
                    self.resolve_spark_tz(info.config_options())?
                } else {
                    SparkTimeZone::FixedOffset(0)
                };
                if truncate_timestamp_ticks(target_ticks, *unit, level, &spark_tz)
                    != Some(target_ticks)
                {
                    return Ok(PreimageResult::None);
                }
                let ticks_per_sec: i64 = match unit {
                    TimeUnit::Second => 1,
                    TimeUnit::Millisecond => 1_000,
                    TimeUnit::Microsecond => 1_000_000,
                    TimeUnit::Nanosecond => 1_000_000_000,
                };

                let hi_ticks: i64 = match level {
                    TruncLevel::Microsecond => {
                        let step = match unit {
                            TimeUnit::Nanosecond => 1_000,
                            _ => 1,
                        };
                        let Some(h) = target_ticks.checked_add(step) else {
                            return Ok(PreimageResult::None);
                        };
                        h
                    }
                    TruncLevel::Millisecond => {
                        let step = match unit {
                            TimeUnit::Nanosecond => 1_000_000,
                            TimeUnit::Microsecond => 1_000,
                            _ => 1,
                        };
                        let Some(h) = target_ticks.checked_add(step) else {
                            return Ok(PreimageResult::None);
                        };
                        h
                    }
                    TruncLevel::Second => {
                        let Some(h) = target_ticks.checked_add(ticks_per_sec) else {
                            return Ok(PreimageResult::None);
                        };
                        h
                    }
                    TruncLevel::Minute | TruncLevel::Hour => {
                        let step = if level == TruncLevel::Minute {
                            60_i64.saturating_mul(ticks_per_sec)
                        } else {
                            3_600_i64.saturating_mul(ticks_per_sec)
                        };
                        let Some(next_t) = target_ticks.checked_add(step) else {
                            return Ok(PreimageResult::None);
                        };
                        if tz_opt.is_some()
                            && (!is_offset_stable_36h(&spark_tz, target_ticks, *unit)
                                || !is_offset_stable_36h(&spark_tz, next_t, *unit)
                                || spark_tz.offset_secs_at_utc_ticks(target_ticks, *unit)
                                    != spark_tz.offset_secs_at_utc_ticks(next_t, *unit))
                        {
                            return Ok(PreimageResult::None);
                        }
                        next_t
                    }
                    TruncLevel::Day
                    | TruncLevel::Week
                    | TruncLevel::Month
                    | TruncLevel::Quarter
                    | TruncLevel::Year => {
                        let off_secs = spark_tz.offset_secs_at_utc_ticks(target_ticks, *unit);
                        let local_ticks = i128::from(target_ticks)
                            + i128::from(off_secs) * i128::from(ticks_per_sec);
                        let ticks_per_day = 86_400_i128 * i128::from(ticks_per_sec);
                        let Ok(start_days) = i64::try_from(local_ticks.div_euclid(ticks_per_day))
                        else {
                            return Ok(PreimageResult::None);
                        };
                        let Some(next_days) = next_date_boundary_days(start_days, level) else {
                            return Ok(PreimageResult::None);
                        };
                        let (Ok(start_d32), Ok(next_d32)) =
                            (i32::try_from(start_days), i32::try_from(next_days))
                        else {
                            return Ok(PreimageResult::None);
                        };
                        if tz_opt.is_some() {
                            let (Some(s_us), Some(n_us)) = (
                                spark_tz.days_to_utc_micros(start_d32),
                                spark_tz.days_to_utc_micros(next_d32),
                            ) else {
                                return Ok(PreimageResult::None);
                            };
                            let Some(next_t) = spark_tz.days_to_utc_ticks(next_d32, *unit) else {
                                return Ok(PreimageResult::None);
                            };
                            if !is_offset_stable_36h(&spark_tz, s_us, TimeUnit::Microsecond)
                                || !is_offset_stable_36h(&spark_tz, n_us, TimeUnit::Microsecond)
                                || !is_offset_stable_36h(&spark_tz, next_t, *unit)
                                || spark_tz.offset_secs_at_utc_ticks(target_ticks, *unit)
                                    != spark_tz.offset_secs_at_utc_ticks(next_t, *unit)
                            {
                                return Ok(PreimageResult::None);
                            }
                            next_t
                        } else {
                            let Ok(h) = i64::try_from(i128::from(next_d32) * ticks_per_day) else {
                                return Ok(PreimageResult::None);
                            };
                            h
                        }
                    }
                };

                if target_ticks >= hi_ticks {
                    return Ok(PreimageResult::None);
                }
                let make_ts = |v: i64| match unit {
                    TimeUnit::Second => ScalarValue::TimestampSecond(Some(v), tz_opt.clone()),
                    TimeUnit::Millisecond => {
                        ScalarValue::TimestampMillisecond(Some(v), tz_opt.clone())
                    }
                    TimeUnit::Microsecond => {
                        ScalarValue::TimestampMicrosecond(Some(v), tz_opt.clone())
                    }
                    TimeUnit::Nanosecond => {
                        ScalarValue::TimestampNanosecond(Some(v), tz_opt.clone())
                    }
                };
                Ok(PreimageResult::Range {
                    expr: value_expr.clone(),
                    interval: Box::new(Interval::try_new(
                        make_ts(target_ticks),
                        make_ts(hi_ticks),
                    )?),
                })
            }
            _ => Ok(PreimageResult::None),
        }
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.inner.documentation()
    }
}

trait IntoDfResult<T> {
    fn into_err(self) -> Result<T>;
}

impl<T> IntoDfResult<T> for datafusion_common::DataFusionError {
    fn into_err(self) -> Result<T> {
        Err(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_coarse_unit_truncates_out_of_nanosecond_range() {
        let utc = SparkTimeZone::FixedOffset(0);
        let los_angeles =
            SparkTimeZone::parse("America/Los_Angeles").unwrap_or_else(|_| unreachable!());
        // 1582-10-15 05:30:00 UTC
        let micros = -12_219_273_000_000_000;
        assert_eq!(
            truncate_timestamp_ticks(micros, TimeUnit::Microsecond, TruncLevel::Day, &utc),
            Some(-12_219_292_800_000_000)
        );
        assert_eq!(
            truncate_timestamp_ticks(micros, TimeUnit::Microsecond, TruncLevel::Hour, &utc),
            Some(-12_219_274_800_000_000)
        );
        assert_eq!(
            truncate_timestamp_ticks(micros, TimeUnit::Microsecond, TruncLevel::Month, &utc),
            Some(-12_220_502_400_000_000)
        );
        // 1582-10-14 21:37:02 in local mean time (-07:52:58), whose day starts at 07:52:58 UTC.
        assert_eq!(
            truncate_timestamp_ticks(micros, TimeUnit::Microsecond, TruncLevel::Day, &los_angeles),
            Some(-12_219_350_822_000_000)
        );
    }
}
