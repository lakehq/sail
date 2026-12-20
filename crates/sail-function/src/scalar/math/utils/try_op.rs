// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, Int32Array, Int64Array,
    IntervalMonthDayNanoArray, IntervalMonthDayNanoBuilder, PrimitiveArray, PrimitiveBuilder,
};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType,
    DurationSecondType, Field, FieldRef, Float64Type, Int32Type, Int64Type, IntervalDayTime,
    IntervalDayTimeType, IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit,
    IntervalYearMonthType, TimeUnit,
};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err};
use datafusion_expr::ReturnFieldArgs;
use datafusion_expr_common::columnar_value::ColumnarValue;
use sail_common::datetime::calendar::unit_rank;
use sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY;
use sail_common_datafusion::metadata::widest_interval_metadata;

use crate::error::unsupported_data_types_exec_err;

const DAY_NANOS_I128: i128 = 86_400_000_000_000;

#[inline]
pub fn finer_time_unit(u1: TimeUnit, u2: TimeUnit) -> TimeUnit {
    if unit_rank(u1) >= unit_rank(u2) {
        u1
    } else {
        u2
    }
}

#[inline]
pub fn is_small_date_offset_int(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::UInt8 | DataType::UInt16
    )
}

#[inline]
pub fn as_primitive_checked<'a, T: ArrowPrimitiveType>(
    array: &'a ArrayRef,
    fn_name: &str,
) -> Result<&'a PrimitiveArray<T>> {
    array.as_primitive_opt::<T>().ok_or_else(|| {
        exec_datafusion_err!("unexpected array type {} in `{fn_name}`", array.data_type())
    })
}

pub fn try_op_return_field(
    name: &str,
    data_type: DataType,
    args: &ReturnFieldArgs,
) -> Result<FieldRef> {
    let mut field = Field::new(name, data_type, true);
    if matches!(
        field.data_type(),
        DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::DayTime) | DataType::Duration(_)
    ) && let Some(interval) = widest_interval_metadata(
        args.arg_fields
            .iter()
            .map(AsRef::as_ref)
            .zip(args.scalar_arguments.iter().copied()),
    )? {
        field
            .metadata_mut()
            .insert(SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(), interval);
    }
    Ok(Arc::new(field))
}

pub fn binary_op_scalar_or_array<T: ArrowPrimitiveType>(
    left: &ColumnarValue,
    right: &ColumnarValue,
    result: PrimitiveArray<T>,
) -> Result<ColumnarValue> {
    if matches!(left, ColumnarValue::Scalar(_)) && matches!(right, ColumnarValue::Scalar(_)) {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &result, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(Arc::new(result)))
    }
}

pub fn try_op_interval_yearmonth<F>(
    left: &PrimitiveArray<IntervalYearMonthType>,
    right: &PrimitiveArray<IntervalYearMonthType>,
    op: F,
) -> PrimitiveArray<IntervalYearMonthType>
where
    F: Fn(i32, i32) -> Option<i32>,
{
    try_binary_op_primitive(left, right, op)
}

pub fn try_binary_op_primitive<T, F>(
    left: &PrimitiveArray<T>,
    right: &PrimitiveArray<T>,
    op: F,
) -> PrimitiveArray<T>
where
    T: ArrowPrimitiveType,
    F: Fn(T::Native, T::Native) -> Option<T::Native>,
{
    let mut builder = PrimitiveBuilder::<T>::with_capacity(left.len());
    for i in 0..left.len() {
        if left.is_null(i) || right.is_null(i) {
            builder.append_null();
        } else {
            builder.append_option(op(left.value(i), right.value(i)));
        }
    }
    builder.finish()
}

pub fn try_binary_op_to_float64<T, F>(
    left: &PrimitiveArray<T>,
    right: &PrimitiveArray<T>,
    op: F,
) -> PrimitiveArray<Float64Type>
where
    T: ArrowPrimitiveType,
    F: Fn(T::Native, T::Native) -> Option<f64>,
{
    let mut builder = PrimitiveBuilder::<Float64Type>::with_capacity(left.len());
    for i in 0..left.len() {
        if left.is_null(i) || right.is_null(i) {
            builder.append_null();
        } else {
            builder.append_option(op(left.value(i), right.value(i)));
        }
    }
    builder.finish()
}

pub fn try_binary_op_date32_i32<F>(
    date_array: &PrimitiveArray<Date32Type>,
    days_array: &PrimitiveArray<Int32Type>,
    op: F,
) -> PrimitiveArray<Date32Type>
where
    F: Fn(i32, i32) -> Option<i32>,
{
    let mut builder = PrimitiveBuilder::<Date32Type>::with_capacity(date_array.len());
    for i in 0..date_array.len() {
        if date_array.is_null(i) || days_array.is_null(i) {
            builder.append_null();
        } else {
            builder.append_option(op(date_array.value(i), days_array.value(i)));
        }
    }
    builder.finish()
}

pub fn try_binary_duration<F>(
    left: &ColumnarValue,
    right: &ColumnarValue,
    left_arr: &ArrayRef,
    right_arr: &ArrayRef,
    fn_name: &str,
    op: F,
) -> Result<ColumnarValue>
where
    F: Fn(i64, i64) -> Option<i64>,
{
    match (left_arr.data_type(), right_arr.data_type()) {
        (DataType::Duration(TimeUnit::Second), DataType::Duration(TimeUnit::Second)) => {
            let l = as_primitive_checked::<DurationSecondType>(left_arr, fn_name)?;
            let r = as_primitive_checked::<DurationSecondType>(right_arr, fn_name)?;
            binary_op_scalar_or_array(left, right, try_binary_op_primitive(l, r, op))
        }
        (DataType::Duration(TimeUnit::Millisecond), DataType::Duration(TimeUnit::Millisecond)) => {
            let l = as_primitive_checked::<DurationMillisecondType>(left_arr, fn_name)?;
            let r = as_primitive_checked::<DurationMillisecondType>(right_arr, fn_name)?;
            binary_op_scalar_or_array(left, right, try_binary_op_primitive(l, r, op))
        }
        (DataType::Duration(TimeUnit::Microsecond), DataType::Duration(TimeUnit::Microsecond)) => {
            let l = as_primitive_checked::<DurationMicrosecondType>(left_arr, fn_name)?;
            let r = as_primitive_checked::<DurationMicrosecondType>(right_arr, fn_name)?;
            binary_op_scalar_or_array(left, right, try_binary_op_primitive(l, r, op))
        }
        (DataType::Duration(TimeUnit::Nanosecond), DataType::Duration(TimeUnit::Nanosecond)) => {
            let l = as_primitive_checked::<DurationNanosecondType>(left_arr, fn_name)?;
            let r = as_primitive_checked::<DurationNanosecondType>(right_arr, fn_name)?;
            binary_op_scalar_or_array(left, right, try_binary_op_primitive(l, r, op))
        }
        (l, r) => Err(unsupported_data_types_exec_err(
            fn_name,
            "Duration",
            &[l.clone(), r.clone()],
        )),
    }
}

pub fn try_add_interval_monthdaynano(
    l: &PrimitiveArray<IntervalMonthDayNanoType>,
    r: &PrimitiveArray<IntervalMonthDayNanoType>,
) -> PrimitiveArray<IntervalMonthDayNanoType> {
    try_binary_op_primitive(l, r, |a, b| a.checked_add(b))
}

pub fn try_sub_interval_monthdaynano(
    l: &PrimitiveArray<IntervalMonthDayNanoType>,
    r: &PrimitiveArray<IntervalMonthDayNanoType>,
) -> PrimitiveArray<IntervalMonthDayNanoType> {
    try_binary_op_primitive(l, r, |a, b| a.checked_sub(b))
}

pub fn try_add_interval_daytime(
    l: &PrimitiveArray<IntervalDayTimeType>,
    r: &PrimitiveArray<IntervalDayTimeType>,
) -> PrimitiveArray<IntervalDayTimeType> {
    try_binary_op_primitive(l, r, |a, b| {
        Some(IntervalDayTime::new(
            a.days.checked_add(b.days)?,
            a.milliseconds.checked_add(b.milliseconds)?,
        ))
    })
}

pub fn try_sub_interval_daytime(
    l: &PrimitiveArray<IntervalDayTimeType>,
    r: &PrimitiveArray<IntervalDayTimeType>,
) -> PrimitiveArray<IntervalDayTimeType> {
    try_binary_op_primitive(l, r, |a, b| {
        Some(IntervalDayTime::new(
            a.days.checked_sub(b.days)?,
            a.milliseconds.checked_sub(b.milliseconds)?,
        ))
    })
}

pub fn try_op_interval_yearmonth_i32<F>(
    intervals: &PrimitiveArray<IntervalYearMonthType>,
    scalars: &PrimitiveArray<Int32Type>,
    op: F,
) -> PrimitiveArray<IntervalYearMonthType>
where
    F: Fn(i32, i32) -> Option<i32>,
{
    let mut builder = PrimitiveBuilder::<IntervalYearMonthType>::with_capacity(intervals.len());
    for i in 0..intervals.len() {
        if intervals.is_null(i) || scalars.is_null(i) {
            builder.append_null();
        } else {
            builder.append_option(op(intervals.value(i), scalars.value(i)));
        }
    }
    builder.finish()
}

pub fn try_op_interval_monthdaynano_i32<F>(
    intervals: &PrimitiveArray<IntervalMonthDayNanoType>,
    scalars: &PrimitiveArray<Int32Type>,
    op: F,
) -> PrimitiveArray<IntervalMonthDayNanoType>
where
    F: Fn(i64, i32) -> Option<i64>,
{
    let mut builder = PrimitiveBuilder::<IntervalMonthDayNanoType>::with_capacity(intervals.len());
    for i in 0..intervals.len() {
        if intervals.is_null(i) || scalars.is_null(i) {
            builder.append_null();
        } else {
            let interval = intervals.value(i);
            let scalar = scalars.value(i);
            let months = op(interval.months as i64, scalar).and_then(|v| v.try_into().ok());
            let days = op(interval.days as i64, scalar).and_then(|v| v.try_into().ok());
            let nanos = op(interval.nanoseconds, scalar);
            match (months, days, nanos) {
                (Some(m), Some(d), Some(n)) => {
                    builder.append_value(IntervalMonthDayNanoType::make_value(m, d, n));
                }
                _ => builder.append_null(),
            }
        }
    }
    builder.finish()
}

pub fn try_op_interval_monthdaynano_i64<F>(
    intervals: &PrimitiveArray<IntervalMonthDayNanoType>,
    scalars: &PrimitiveArray<Int64Type>,
    op: F,
) -> PrimitiveArray<IntervalMonthDayNanoType>
where
    F: Fn(i64, i64) -> Option<i64>,
{
    let mut builder = PrimitiveBuilder::<IntervalMonthDayNanoType>::with_capacity(intervals.len());
    for i in 0..intervals.len() {
        if intervals.is_null(i) || scalars.is_null(i) {
            builder.append_null();
        } else {
            let interval = intervals.value(i);
            let scalar = scalars.value(i);
            let months = op(interval.months as i64, scalar).and_then(|v| i32::try_from(v).ok());
            let days = op(interval.days as i64, scalar).and_then(|v| i32::try_from(v).ok());
            let nanos = op(interval.nanoseconds, scalar);
            match (months, days, nanos) {
                (Some(m), Some(d), Some(n)) => {
                    builder.append_value(IntervalMonthDayNanoType::make_value(m, d, n));
                }
                _ => builder.append_null(),
            }
        }
    }
    builder.finish()
}

fn div_monthdaynano_by_i64_one(
    iv: IntervalMonthDayNano,
    denom: i64,
) -> Option<IntervalMonthDayNano> {
    if denom == 0 {
        return None;
    }
    let months_out = (iv.months as i64).checked_div(denom)? as i32;
    let total_i128 = (iv.days as i128)
        .checked_mul(DAY_NANOS_I128)
        .and_then(|v| v.checked_add(iv.nanoseconds as i128))?;
    let q = (total_i128 as f64) / (denom as f64);
    let q_rounded = q.round() as i128;
    let days = (q_rounded / DAY_NANOS_I128) as i32;
    let nanos = (q_rounded % DAY_NANOS_I128) as i64;
    Some(IntervalMonthDayNano::new(months_out, days, nanos))
}

pub fn try_div_interval_monthdaynano_i32(
    intervals: &IntervalMonthDayNanoArray,
    divisors: &Int32Array,
) -> Result<IntervalMonthDayNanoArray> {
    let len = intervals.len().max(divisors.len());
    let mut b = IntervalMonthDayNanoBuilder::with_capacity(len);
    for i in 0..len {
        let iv_is_null = i >= intervals.len() || intervals.is_null(i);
        let d_is_null = i >= divisors.len() || divisors.is_null(i);
        if iv_is_null || d_is_null {
            b.append_null();
            continue;
        }
        let iv = intervals.value(i.min(intervals.len().saturating_sub(1)));
        let denom = i64::from(divisors.value(i.min(divisors.len().saturating_sub(1))));
        b.append_option(div_monthdaynano_by_i64_one(iv, denom));
    }
    Ok(b.finish())
}

pub fn try_div_interval_monthdaynano_i64(
    intervals: &IntervalMonthDayNanoArray,
    divisors: &Int64Array,
) -> Result<IntervalMonthDayNanoArray> {
    let len = intervals.len().max(divisors.len());
    let mut b = IntervalMonthDayNanoBuilder::with_capacity(len);
    for i in 0..len {
        let iv_is_null = i >= intervals.len() || intervals.is_null(i);
        let d_is_null = i >= divisors.len() || divisors.is_null(i);
        if iv_is_null || d_is_null {
            b.append_null();
            continue;
        }
        let iv = intervals.value(i.min(intervals.len().saturating_sub(1)));
        let denom = divisors.value(i.min(divisors.len().saturating_sub(1)));
        b.append_option(div_monthdaynano_by_i64_one(iv, denom));
    }
    Ok(b.finish())
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;
    use datafusion::arrow::array::Date32Array;
    use datafusion_common::DataFusionError;

    use super::*;

    fn days_since_1970(date: &str) -> Result<i32> {
        let base = NaiveDate::from_ymd_opt(1970, 1, 1)
            .ok_or_else(|| DataFusionError::Execution("Invalid base date: 1970-01-01".into()))?;
        let d = NaiveDate::parse_from_str(date, "%Y-%m-%d").map_err(|e| {
            DataFusionError::Execution(format!("Invalid date string '{date}': {e}"))
        })?;
        Ok(d.signed_duration_since(base).num_days() as i32)
    }

    fn to_date32_array(dates: &[Option<&str>]) -> Result<Date32Array> {
        let mut values = Vec::with_capacity(dates.len());
        for s in dates {
            match s {
                Some(d) => values.push(Some(days_since_1970(d)?)),
                None => values.push(None),
            }
        }
        Ok(Date32Array::from(values))
    }

    mod tests_add {
        use datafusion::arrow::array::{Date32Array, Int32Array, Int64Array};
        use datafusion::arrow::datatypes::{Int64Type, IntervalMonthDayNano};

        use super::*;

        #[test]
        fn test_try_add_manual_i32_no_overflow() {
            let left = Int32Array::from(vec![Some(1), Some(2), Some(3)]);
            let right = Int32Array::from(vec![Some(10), Some(20), Some(30)]);
            let result = try_binary_op_primitive::<Int32Type, _>(&left, &right, i32::checked_add);
            let expected = Int32Array::from(vec![Some(11), Some(22), Some(33)]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_add_manual_i32_with_nulls() {
            let left = Int32Array::from(vec![Some(1), None, Some(3)]);
            let right = Int32Array::from(vec![Some(10), Some(20), None]);
            let result = try_binary_op_primitive::<Int32Type, _>(&left, &right, i32::checked_add);
            let expected = Int32Array::from(vec![Some(11), None, None]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_add_manual_i32_overflow() {
            let left = Int32Array::from(vec![Some(i32::MAX), Some(i32::MIN)]);
            let right = Int32Array::from(vec![Some(1), Some(-1)]);
            let result = try_binary_op_primitive::<Int32Type, _>(&left, &right, i32::checked_add);
            let expected = Int32Array::from(vec![None, None]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_add_manual_i64_no_overflow() {
            let left = Int64Array::from(vec![Some(1), Some(2), Some(3)]);
            let right = Int64Array::from(vec![Some(10), Some(20), Some(30)]);
            let result = try_binary_op_primitive::<Int64Type, _>(&left, &right, i64::checked_add);
            let expected = Int64Array::from(vec![Some(11), Some(22), Some(33)]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_add_manual_i64_with_nulls() {
            let left = Int64Array::from(vec![Some(1), None, Some(3)]);
            let right = Int64Array::from(vec![Some(10), Some(20), None]);
            let result = try_binary_op_primitive::<Int64Type, _>(&left, &right, i64::checked_add);
            let expected = Int64Array::from(vec![Some(11), None, None]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_add_manual_i64_overflow() -> Result<()> {
            let left = Int64Array::from(vec![Some(i64::MAX), Some(i64::MIN)]);
            let right = Int64Array::from(vec![Some(1), Some(-1)]);
            let result = try_binary_op_primitive::<Int64Type, _>(&left, &right, i64::checked_add);
            let expected = Int64Array::from(vec![None, None]);
            assert_eq!(result, expected);
            Ok(())
        }

        #[test]
        fn test_add_days_basic() -> Result<()> {
            let dates = to_date32_array(&[
                Some("2015-09-30"),
                Some("2000-01-01"),
                Some("2021-01-01"),
                None,
            ])?;
            let days = Int32Array::from(vec![Some(1), Some(366), Some(1), Some(100)]);
            let result = try_binary_op_date32_i32(&dates, &days, i32::checked_add);
            let expected = to_date32_array(&[
                Some("2015-10-01"),
                Some("2001-01-01"),
                Some("2021-01-02"),
                None,
            ])?;
            assert_eq!(result, expected);
            Ok(())
        }

        #[test]
        fn test_add_days_with_nulls() -> Result<()> {
            let dates = to_date32_array(&[Some("2020-01-01"), None, Some("2022-01-01")])?;
            let days = Int32Array::from(vec![None, Some(30), Some(365)]);
            let result = try_binary_op_date32_i32(&dates, &days, i32::checked_add);
            let expected = to_date32_array(&[None, None, Some("2023-01-01")])?;
            assert_eq!(result, expected);
            Ok(())
        }

        #[test]
        fn test_add_days_overflow() -> Result<()> {
            let dates = Date32Array::from(vec![Some(i32::MAX)]);
            let days = Int32Array::from(vec![Some(1)]);
            let result = try_binary_op_date32_i32(&dates, &days, i32::checked_add);
            let expected = Date32Array::from(vec![None]);
            assert_eq!(result, expected);
            Ok(())
        }

        #[test]
        fn test_add_interval_monthdaynano_basic() {
            let l = IntervalMonthDayNanoArray::from(vec![
                Some(IntervalMonthDayNano::new(1, 2, 3)),
                Some(IntervalMonthDayNano::new(0, 100, 1000)),
                None,
            ]);
            let r = IntervalMonthDayNanoArray::from(vec![
                Some(IntervalMonthDayNano::new(4, 5, 6)),
                Some(IntervalMonthDayNano::new(0, 50, 2000)),
                Some(IntervalMonthDayNano::new(1, 1, 1)),
            ]);
            let result = try_add_interval_monthdaynano(&l, &r);
            let expected = IntervalMonthDayNanoArray::from(vec![
                Some(IntervalMonthDayNano::new(5, 7, 9)),
                Some(IntervalMonthDayNano::new(0, 150, 3000)),
                None,
            ]);
            assert_eq!(result, expected);
        }
    }

    mod tests_sub {
        use datafusion::arrow::array::{Date32Array, Int32Array, Int64Array};
        use datafusion::arrow::datatypes::Int64Type;

        use super::*;

        #[test]
        fn test_try_sub_i32_no_overflow() {
            let left = Int32Array::from(vec![Some(10), Some(5), Some(3)]);
            let right = Int32Array::from(vec![Some(1), Some(2), Some(3)]);
            let result = try_binary_op_primitive::<Int32Type, _>(&left, &right, i32::checked_sub);
            let expected = Int32Array::from(vec![Some(9), Some(3), Some(0)]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_sub_i32_with_nulls() {
            let left = Int32Array::from(vec![Some(10), None, Some(3)]);
            let right = Int32Array::from(vec![Some(1), Some(2), None]);
            let result = try_binary_op_primitive::<Int32Type, _>(&left, &right, i32::checked_sub);
            let expected = Int32Array::from(vec![Some(9), None, None]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_sub_i32_overflow() {
            let left = Int32Array::from(vec![Some(i32::MIN), Some(i32::MAX)]);
            let right = Int32Array::from(vec![Some(1), Some(-1)]);
            let result = try_binary_op_primitive::<Int32Type, _>(&left, &right, i32::checked_sub);
            let expected = Int32Array::from(vec![None, None]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_sub_i64_no_overflow() {
            let left = Int64Array::from(vec![Some(10), Some(5), Some(3)]);
            let right = Int64Array::from(vec![Some(1), Some(2), Some(3)]);
            let result = try_binary_op_primitive::<Int64Type, _>(&left, &right, i64::checked_sub);
            let expected = Int64Array::from(vec![Some(9), Some(3), Some(0)]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_sub_i64_with_nulls() {
            let left = Int64Array::from(vec![Some(10), None, Some(3)]);
            let right = Int64Array::from(vec![Some(1), Some(2), None]);
            let result = try_binary_op_primitive::<Int64Type, _>(&left, &right, i64::checked_sub);
            let expected = Int64Array::from(vec![Some(9), None, None]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_sub_i64_overflow() {
            let left = Int64Array::from(vec![Some(i64::MIN), Some(i64::MAX)]);
            let right = Int64Array::from(vec![Some(1), Some(-1)]);
            let result = try_binary_op_primitive::<Int64Type, _>(&left, &right, i64::checked_sub);
            let expected = Int64Array::from(vec![None, None]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_sub_days_basic() -> Result<()> {
            let dates = to_date32_array(&[
                Some("2015-10-01"),
                Some("2001-01-01"),
                Some("2021-01-02"),
                None,
            ])?;
            let days = Int32Array::from(vec![Some(1), Some(366), Some(1), Some(100)]);
            let result = try_binary_op_date32_i32(&dates, &days, i32::checked_sub);
            let expected = to_date32_array(&[
                Some("2015-09-30"),
                Some("2000-01-01"),
                Some("2021-01-01"),
                None,
            ])?;
            assert_eq!(result, expected);
            Ok(())
        }

        #[test]
        fn test_sub_days_with_nulls() -> Result<()> {
            let dates = to_date32_array(&[Some("2020-01-01"), None, Some("2023-01-01")])?;
            let days = Int32Array::from(vec![None, Some(30), Some(365)]);
            let result = try_binary_op_date32_i32(&dates, &days, i32::checked_sub);
            let expected = to_date32_array(&[None, None, Some("2022-01-01")])?;
            assert_eq!(result, expected);
            Ok(())
        }

        #[test]
        fn test_sub_days_overflow() -> Result<()> {
            let dates = Date32Array::from(vec![Some(i32::MIN)]);
            let days = Int32Array::from(vec![Some(1)]);
            let result = try_binary_op_date32_i32(&dates, &days, i32::checked_sub);
            let expected = Date32Array::from(vec![None]);
            assert_eq!(result, expected);
            Ok(())
        }
    }

    mod tests_mult {
        use datafusion::arrow::array::{Int32Array, Int64Array};
        use datafusion::arrow::datatypes::{Int32Type, Int64Type};

        use super::*;

        #[test]
        fn test_try_mult_i32_no_overflow() {
            let left = Int32Array::from(vec![Some(2), Some(3), Some(4)]);
            let right = Int32Array::from(vec![Some(5), Some(6), Some(7)]);
            let result = try_binary_op_primitive::<Int32Type, _>(&left, &right, i32::checked_mul);
            let expected = Int32Array::from(vec![Some(10), Some(18), Some(28)]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_mult_i32_with_nulls() {
            let left = Int32Array::from(vec![Some(2), None, Some(4)]);
            let right = Int32Array::from(vec![Some(5), Some(6), None]);
            let result = try_binary_op_primitive::<Int32Type, _>(&left, &right, i32::checked_mul);
            let expected = Int32Array::from(vec![Some(10), None, None]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_mult_i32_overflow() {
            let left = Int32Array::from(vec![Some(i32::MAX), Some(i32::MIN)]);
            let right = Int32Array::from(vec![Some(2), Some(2)]);
            let result = try_binary_op_primitive::<Int32Type, _>(&left, &right, i32::checked_mul);
            let expected = Int32Array::from(vec![None, None]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_mult_i64_no_overflow() {
            let left = Int64Array::from(vec![Some(2), Some(3), Some(4)]);
            let right = Int64Array::from(vec![Some(5), Some(6), Some(7)]);
            let result = try_binary_op_primitive::<Int64Type, _>(&left, &right, i64::checked_mul);
            let expected = Int64Array::from(vec![Some(10), Some(18), Some(28)]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_mult_i64_with_nulls() {
            let left = Int64Array::from(vec![Some(2), None, Some(4)]);
            let right = Int64Array::from(vec![Some(5), Some(6), None]);
            let result = try_binary_op_primitive::<Int64Type, _>(&left, &right, i64::checked_mul);
            let expected = Int64Array::from(vec![Some(10), None, None]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_mult_i64_overflow() {
            let left = Int64Array::from(vec![Some(i64::MAX), Some(i64::MIN)]);
            let right = Int64Array::from(vec![Some(2), Some(2)]);
            let result = try_binary_op_primitive::<Int64Type, _>(&left, &right, i64::checked_mul);
            let expected = Int64Array::from(vec![None, None]);
            assert_eq!(result, expected);
        }
    }

    mod tests_div {
        use datafusion::arrow::array::{Int32Array, Int64Array};
        use datafusion::arrow::datatypes::{Int32Type, Int64Type};

        use super::*;

        #[test]
        fn test_try_div_i32_no_overflow() {
            let left = Int32Array::from(vec![Some(10), Some(20), Some(30)]);
            let right = Int32Array::from(vec![Some(2), Some(4), Some(5)]);
            let result = try_binary_op_primitive::<Int32Type, _>(&left, &right, i32::checked_div);
            let expected = Int32Array::from(vec![Some(5), Some(5), Some(6)]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_div_i32_with_nulls() {
            let left = Int32Array::from(vec![Some(10), None, Some(30)]);
            let right = Int32Array::from(vec![Some(2), Some(4), None]);
            let result = try_binary_op_primitive::<Int32Type, _>(&left, &right, i32::checked_div);
            let expected = Int32Array::from(vec![Some(5), None, None]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_div_i32_div_by_zero() {
            let left = Int32Array::from(vec![Some(10), Some(20), Some(30)]);
            let right = Int32Array::from(vec![Some(2), Some(0), Some(3)]);
            let result = try_binary_op_primitive::<Int32Type, _>(&left, &right, i32::checked_div);
            let expected = Int32Array::from(vec![Some(5), None, Some(10)]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_div_i64_no_overflow() {
            let left = Int64Array::from(vec![Some(100), Some(200), Some(300)]);
            let right = Int64Array::from(vec![Some(10), Some(20), Some(25)]);
            let result = try_binary_op_primitive::<Int64Type, _>(&left, &right, i64::checked_div);
            let expected = Int64Array::from(vec![Some(10), Some(10), Some(12)]);
            assert_eq!(result, expected);
        }

        #[test]
        fn test_try_div_i64_div_by_zero() {
            let left = Int64Array::from(vec![Some(10), Some(20)]);
            let right = Int64Array::from(vec![Some(0), Some(2)]);
            let result = try_binary_op_primitive::<Int64Type, _>(&left, &right, i64::checked_div);
            let expected = Int64Array::from(vec![None, Some(10)]);
            assert_eq!(result, expected);
        }
    }
}
