// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrowPrimitiveType, Date32Array, Date32Builder, PrimitiveArray, PrimitiveBuilder,
};
use datafusion::arrow::datatypes::{
    ArrowTimestampType, DataType, Date32Type, Field, FieldRef, Float64Type, Int32Type,
    IntervalDayTime, IntervalDayTimeType, IntervalMonthDayNanoType, IntervalUnit,
    IntervalYearMonthType,
};
use datafusion_common::ScalarValue;
use datafusion_expr::ReturnFieldArgs;
use datafusion_expr_common::columnar_value::ColumnarValue;
use sail_common::datetime::calendar::{date32_add_days, date32_add_months};
use sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY;
use sail_common_datafusion::metadata::widest_interval_metadata;

pub fn try_op_return_field(
    name: &str,
    data_type: DataType,
    args: &ReturnFieldArgs,
) -> datafusion_common::Result<FieldRef> {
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
) -> datafusion_common::Result<ColumnarValue> {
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
            let a = left.value(i);
            let b = right.value(i);
            match op(a, b) {
                Some(v) => builder.append_value(v),
                None => builder.append_null(),
            }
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
            let a = left.value(i);
            let b = right.value(i);
            match op(a, b) {
                Some(v) => builder.append_value(v),
                None => builder.append_null(),
            }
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
    let len = date_array.len();
    let mut builder = PrimitiveBuilder::<Date32Type>::with_capacity(len);

    for i in 0..len {
        if date_array.is_null(i) || days_array.is_null(i) {
            builder.append_null();
        } else {
            let base = date_array.value(i);
            let delta = days_array.value(i);

            match op(base, delta) {
                Some(result) => builder.append_value(result),
                None => builder.append_null(),
            }
        }
    }

    builder.finish()
}

pub fn try_op_date32_interval_yearmonth(
    dates: &PrimitiveArray<Date32Type>,
    intervals: &PrimitiveArray<IntervalYearMonthType>,
    negate: bool,
) -> Date32Array {
    let mut builder = Date32Builder::with_capacity(dates.len());

    for i in 0..dates.len() {
        if dates.is_null(i) || intervals.is_null(i) {
            builder.append_null();
            continue;
        }

        let days = dates.value(i);
        let raw_months = intervals.value(i);
        let Some(months) = (if negate {
            raw_months.checked_neg()
        } else {
            Some(raw_months)
        }) else {
            builder.append_null();
            continue;
        };

        match date32_add_months(days, i64::from(months)) {
            Some(result_days) => builder.append_value(result_days),
            None => builder.append_null(),
        }
    }

    builder.finish()
}

pub fn try_op_date32_monthdaynano(
    dates: &PrimitiveArray<Date32Type>,
    intervals: &PrimitiveArray<IntervalMonthDayNanoType>,
    negate: bool,
) -> Date32Array {
    let mut builder = PrimitiveBuilder::<Date32Type>::with_capacity(dates.len());

    for i in 0..dates.len() {
        if dates.is_null(i) || intervals.is_null(i) {
            builder.append_null();
            continue;
        }

        let iv = intervals.value(i);
        if iv.nanoseconds != 0 {
            builder.append_null();
            continue;
        }

        let Some((months, iv_days)) = (if negate {
            iv.months.checked_neg().zip(iv.days.checked_neg())
        } else {
            Some((iv.months, iv.days))
        }) else {
            builder.append_null();
            continue;
        };

        let days = dates.value(i);
        let final_days = date32_add_months(days, i64::from(months))
            .and_then(|d| date32_add_days(d, i64::from(iv_days)));

        match final_days {
            Some(result_days) => builder.append_value(result_days),
            None => builder.append_null(),
        }
    }

    builder.finish()
}

pub fn try_op_timestamp_duration<TTs, TDur, F>(
    timestamps: &PrimitiveArray<TTs>,
    durations: &PrimitiveArray<TDur>,
    tz: Option<Arc<str>>,
    op: F,
) -> PrimitiveArray<TTs>
where
    TTs: ArrowTimestampType<Native = i64>,
    TDur: ArrowPrimitiveType<Native = i64>,
    F: Fn(i64, i64) -> Option<i64>,
{
    let len = timestamps.len();
    let mut builder = PrimitiveBuilder::<TTs>::with_capacity(len);

    for i in 0..len {
        if timestamps.is_null(i) || durations.is_null(i) {
            builder.append_null();
        } else {
            let ts = timestamps.value(i);
            let dur = durations.value(i);
            match op(ts, dur) {
                Some(result) => builder.append_value(result),
                None => builder.append_null(),
            }
        }
    }

    builder.finish().with_timezone_opt(tz)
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

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;
    use datafusion_common::DataFusionError;

    use super::*;
    fn days_since_1970(date: &str) -> datafusion_common::Result<i32> {
        let base = NaiveDate::from_ymd_opt(1970, 1, 1)
            .ok_or_else(|| DataFusionError::Execution("Invalid base date: 1970-01-01".into()))?;

        let d = NaiveDate::parse_from_str(date, "%Y-%m-%d").map_err(|e| {
            DataFusionError::Execution(format!("Invalid date string '{date}': {e}"))
        })?;
        Ok(d.signed_duration_since(base).num_days() as i32)
    }

    fn to_date32_array(dates: &[Option<&str>]) -> datafusion_common::Result<Date32Array> {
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
        use datafusion::arrow::array::{
            Date32Array, DurationMicrosecondArray, Int32Array, Int64Array,
            IntervalMonthDayNanoArray, IntervalYearMonthArray, TimestampMicrosecondArray,
        };
        use datafusion::arrow::datatypes::{
            DurationMicrosecondType, Int64Type, IntervalMonthDayNano, TimestampMicrosecondType,
        };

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
        fn test_try_add_manual_i64_overflow() -> datafusion_common::Result<()> {
            let left = Int64Array::from(vec![Some(i64::MAX), Some(i64::MIN)]);
            let right = Int64Array::from(vec![Some(1), Some(-1)]);
            let result = try_binary_op_primitive::<Int64Type, _>(&left, &right, i64::checked_add);
            let expected = Int64Array::from(vec![None, None]);
            assert_eq!(result, expected);
            Ok(())
        }

        #[test]
        fn test_add_days_basic() -> datafusion_common::Result<()> {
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
        fn test_add_days_with_nulls() -> datafusion_common::Result<()> {
            let dates = to_date32_array(&[Some("2020-01-01"), None, Some("2022-01-01")])?;
            let days = Int32Array::from(vec![None, Some(30), Some(365)]);
            let result = try_binary_op_date32_i32(&dates, &days, i32::checked_add);
            let expected = to_date32_array(&[None, None, Some("2023-01-01")])?;
            assert_eq!(result, expected);
            Ok(())
        }

        #[test]
        fn test_add_days_overflow() -> datafusion_common::Result<()> {
            let dates = Date32Array::from(vec![Some(i32::MAX)]);
            let days = Int32Array::from(vec![Some(1)]);
            let result = try_binary_op_date32_i32(&dates, &days, i32::checked_add);
            let expected = Date32Array::from(vec![None]);
            assert_eq!(result, expected);
            Ok(())
        }

        #[test]
        fn test_add_yearmonth_interval_basic() -> datafusion_common::Result<()> {
            let dates = to_date32_array(&[Some("2015-01-31"), Some("2020-02-29"), None])?;
            let intervals = IntervalYearMonthArray::from(vec![Some(1), Some(12), Some(3)]);
            let result = try_op_date32_interval_yearmonth(&dates, &intervals, false);
            let expected = to_date32_array(&[Some("2015-02-28"), Some("2021-02-28"), None])?;
            assert_eq!(result, expected);
            Ok(())
        }

        #[test]
        fn test_add_yearmonth_interval_negative() -> datafusion_common::Result<()> {
            let dates = to_date32_array(&[Some("2000-07-31"), Some("2021-01-31")])?;
            let intervals = IntervalYearMonthArray::from(vec![Some(-1), Some(-1)]);
            let result = try_op_date32_interval_yearmonth(&dates, &intervals, false);
            let expected = to_date32_array(&[Some("2000-06-30"), Some("2020-12-31")])?;
            assert_eq!(result, expected);
            Ok(())
        }

        #[test]
        fn test_add_yearmonth_interval_nulls() -> datafusion_common::Result<()> {
            let dates = to_date32_array(&[Some("2010-06-15"), None])?;
            let intervals = IntervalYearMonthArray::from(vec![None, Some(5)]);
            let result = try_op_date32_interval_yearmonth(&dates, &intervals, false);
            let expected = to_date32_array(&[None, None])?;
            assert_eq!(result, expected);
            Ok(())
        }

        #[test]
        fn test_add_date32_interval_years() -> datafusion_common::Result<()> {
            let dates = to_date32_array(&[Some("2020-02-29"), Some("2019-06-30")])?;
            let intervals = IntervalYearMonthArray::from(vec![Some(12), Some(24)]);
            let result = try_op_date32_interval_yearmonth(&dates, &intervals, false);
            let expected = to_date32_array(&[Some("2021-02-28"), Some("2021-06-30")])?;
            assert_eq!(result, expected);
            Ok(())
        }

        #[test]
        fn test_add_timestamp_duration() -> datafusion_common::Result<()> {
            let ts = TimestampMicrosecondArray::from(vec![
                Some(1_609_459_200_000_000),
                Some(1_609_545_600_000_000),
                None,
            ]);
            let dur = DurationMicrosecondArray::from(vec![
                Some(86_400_000_000),
                Some(-86_400_000_000),
                Some(1_000),
            ]);
            let result = try_op_timestamp_duration::<
                TimestampMicrosecondType,
                DurationMicrosecondType,
                _,
            >(&ts, &dur, None, i64::checked_add);
            let expected = TimestampMicrosecondArray::from(vec![
                Some(1_609_545_600_000_000),
                Some(1_609_459_200_000_000),
                None,
            ]);
            assert_eq!(result, expected);
            Ok(())
        }

        #[test]
        fn test_add_date32_monthdaynano_basic() -> datafusion_common::Result<()> {
            let dates = to_date32_array(&[
                Some("2022-12-31"),
                Some("2010-12-31"),
                Some("2000-01-01"),
                None,
            ])?;
            let intervals = IntervalMonthDayNanoArray::from(vec![
                Some(IntervalMonthDayNano::new(0, 2, 0)),
                Some(IntervalMonthDayNano::new(1, 1, 0)),
                Some(IntervalMonthDayNano::new(0, 365, 0)),
                None,
            ]);
            let result = try_op_date32_monthdaynano(&dates, &intervals, false);
            let expected = to_date32_array(&[
                Some("2023-01-02"),
                Some("2011-02-01"),
                Some("2000-12-31"),
                None,
            ])?;
            assert_eq!(result, expected);
            Ok(())
        }

        #[test]
        fn test_add_date32_monthdaynano_overflow() -> datafusion_common::Result<()> {
            let dates = Date32Array::from(vec![Some(i32::MAX)]);
            let intervals =
                IntervalMonthDayNanoArray::from(vec![Some(IntervalMonthDayNano::new(0, 1, 0))]);
            let result = try_op_date32_monthdaynano(&dates, &intervals, false);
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

    #[cfg(test)]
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
            let expected = Int32Array::from(vec![None, None]);
            assert_eq!(result.len(), expected.len());
            assert!(result.is_null(0));
            assert!(result.is_null(1));
        }

        #[test]
        fn test_sub_days_basic() -> datafusion_common::Result<()> {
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
        fn test_sub_days_with_nulls() -> datafusion_common::Result<()> {
            let dates = to_date32_array(&[Some("2020-01-01"), None, Some("2023-01-01")])?;
            let days = Int32Array::from(vec![None, Some(30), Some(365)]);
            let result = try_binary_op_date32_i32(&dates, &days, i32::checked_sub);
            let expected = to_date32_array(&[None, None, Some("2022-01-01")])?;
            assert_eq!(result, expected);
            Ok(())
        }

        #[test]
        fn test_sub_days_overflow() -> datafusion_common::Result<()> {
            let dates = Date32Array::from(vec![Some(i32::MIN)]);
            let days = Int32Array::from(vec![Some(1)]);
            let result = try_binary_op_date32_i32(&dates, &days, i32::checked_sub);
            let expected = Date32Array::from(vec![None]);
            assert_eq!(result, expected);
            Ok(())
        }
    }

    #[cfg(test)]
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

    #[cfg(test)]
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
