// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, Int32Array, Int64Array,
    IntervalMonthDayNanoArray, IntervalMonthDayNanoBuilder, PrimitiveArray, PrimitiveBuilder,
};
use datafusion::arrow::datatypes::IntervalUnit::{DayTime, MonthDayNano, YearMonth};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Date64Type, DurationMicrosecondType, DurationMillisecondType,
    DurationNanosecondType, DurationSecondType, Field, FieldRef, Float64Type, Int32Type, Int64Type,
    IntervalDayTime, IntervalDayTimeType, IntervalMonthDayNano, IntervalMonthDayNanoType,
    IntervalUnit, IntervalYearMonthType, TimeUnit,
};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err};
use datafusion_expr::{ReturnFieldArgs, ScalarFunctionArgs};
use datafusion_expr_common::columnar_value::ColumnarValue;
use sail_common::datetime::calendar::{MILLIS_PER_DAY, unit_rank, unit_scale_factor};
use sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY;
use sail_common_datafusion::array::encoding::unpack_columnar_to_array;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::metadata::widest_interval_metadata;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_types_exec_err};

const DAY_NANOS_I128: i128 = 86_400_000_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TryAddSubOp {
    Add,
    Subtract,
}

impl TryAddSubOp {
    fn supported_types(self) -> &'static str {
        match self {
            Self::Add => "Int32, Int64, Date + Int, Duration, or Interval",
            Self::Subtract => "Int32, Int64, Date - Int, Duration, or Interval",
        }
    }
}

#[inline]
fn finer_time_unit(u1: TimeUnit, u2: TimeUnit) -> TimeUnit {
    if unit_rank(u1) >= unit_rank(u2) {
        u1
    } else {
        u2
    }
}

#[inline]
fn is_small_date_offset_int(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::UInt8 | DataType::UInt16
    )
}

#[inline]
fn is_date_type(dt: &DataType) -> bool {
    matches!(dt, DataType::Date32 | DataType::Date64)
}

#[inline]
fn as_primitive_checked<'a, T: ArrowPrimitiveType>(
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

pub fn try_add_sub_return_field(
    op: TryAddSubOp,
    name: &str,
    args: &ReturnFieldArgs,
) -> Result<FieldRef> {
    let [left_f, right_f] = take_function_args(name, args.arg_fields)?;
    let (l, r) = (
        unwrap_dictionary_and_ree(left_f.data_type()),
        unwrap_dictionary_and_ree(right_f.data_type()),
    );
    let data_type = match (l, r) {
        (DataType::Null, DataType::Null) => DataType::Float64,
        (DataType::Float64, DataType::Float64 | DataType::Null)
        | (DataType::Null, DataType::Float64) => DataType::Float64,
        (DataType::Int32, DataType::Int32 | DataType::Null) | (DataType::Null, DataType::Int32) => {
            DataType::Int32
        }
        (DataType::Int64, DataType::Int64 | DataType::Int32 | DataType::Null)
        | (DataType::Int32 | DataType::Null, DataType::Int64) => DataType::Int64,
        (d, other) if is_date_type(d) && (is_small_date_offset_int(other) || other.is_null()) => {
            DataType::Date32
        }
        (other, d)
            if op == TryAddSubOp::Add
                && is_date_type(d)
                && (is_small_date_offset_int(other) || other.is_null()) =>
        {
            DataType::Date32
        }
        (DataType::Interval(u1), DataType::Interval(u2))
            if u1 == u2 && matches!(u1, YearMonth | DayTime | MonthDayNano) =>
        {
            DataType::Interval(*u1)
        }
        (DataType::Interval(u), DataType::Null) | (DataType::Null, DataType::Interval(u))
            if matches!(u, YearMonth | DayTime | MonthDayNano) =>
        {
            DataType::Interval(*u)
        }
        (DataType::Duration(u1), DataType::Duration(u2)) => {
            DataType::Duration(finer_time_unit(*u1, *u2))
        }
        (DataType::Duration(u), DataType::Null) | (DataType::Null, DataType::Duration(u)) => {
            DataType::Duration(*u)
        }
        _ => {
            return Err(unsupported_data_types_exec_err(
                name,
                op.supported_types(),
                &[left_f.data_type().clone(), right_f.data_type().clone()],
            ));
        }
    };
    try_op_return_field(name, data_type, args)
}

pub fn try_add_sub_coerce_types(
    op: TryAddSubOp,
    fn_name: &str,
    types: &[DataType],
) -> Result<Vec<DataType>> {
    let [left, right] = take_function_args(fn_name, types)?;
    let (l, r) = (
        unwrap_dictionary_and_ree(left),
        unwrap_dictionary_and_ree(right),
    );
    match (l, r) {
        (DataType::Null, DataType::Null) => Ok(vec![DataType::Float64, DataType::Float64]),
        (d, other) if is_date_type(d) && (is_small_date_offset_int(other) || other.is_null()) => {
            let r_ty = if other == &DataType::Int32 {
                right.clone()
            } else {
                DataType::Int32
            };
            Ok(vec![left.clone(), r_ty])
        }
        (other, d)
            if op == TryAddSubOp::Add
                && is_date_type(d)
                && (is_small_date_offset_int(other) || other.is_null()) =>
        {
            let l_ty = if other == &DataType::Int32 {
                left.clone()
            } else {
                DataType::Int32
            };
            Ok(vec![l_ty, right.clone()])
        }
        (DataType::Null, t) | (t, DataType::Null)
            if matches!(
                t,
                DataType::Float64
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::Interval(YearMonth | DayTime | MonthDayNano)
                    | DataType::Duration(_)
            ) =>
        {
            Ok(vec![t.clone(), t.clone()])
        }
        (DataType::Float64, DataType::Float64)
        | (DataType::Int32, DataType::Int32)
        | (DataType::Int64, DataType::Int64)
        | (DataType::Interval(YearMonth), DataType::Interval(YearMonth))
        | (DataType::Interval(DayTime), DataType::Interval(DayTime))
        | (DataType::Interval(MonthDayNano), DataType::Interval(MonthDayNano)) => {
            Ok(vec![left.clone(), right.clone()])
        }
        (DataType::Int32, DataType::Int64) | (DataType::Int64, DataType::Int32) => {
            Ok(vec![DataType::Int64, DataType::Int64])
        }
        // Keep distinct `Duration` units uncoerced so `try_binary_duration` scales with
        // overflow-returning `checked_mul` (returning NULL instead of throwing on cast overflow).
        (DataType::Duration(_), DataType::Duration(_)) => Ok(vec![left.clone(), right.clone()]),
        _ => Err(unsupported_data_types_exec_err(
            fn_name,
            op.supported_types(),
            types,
        )),
    }
}

pub fn try_add_sub_invoke(
    op: TryAddSubOp,
    fn_name: &str,
    args: &ScalarFunctionArgs,
) -> Result<ColumnarValue> {
    let [left, right] = args.args.as_slice() else {
        return Err(invalid_arg_count_exec_err(fn_name, (2, 2), args.args.len()));
    };
    let len = match (left, right) {
        (ColumnarValue::Array(arr), _) | (_, ColumnarValue::Array(arr)) => arr.len(),
        (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_)) => 1,
    };
    let left_arr = unpack_columnar_to_array(left, len)?;
    let right_arr = unpack_columnar_to_array(right, len)?;
    if left_arr.len() != right_arr.len() {
        return exec_err!(
            "`{fn_name}` input arrays must have equal length, got {} and {}",
            left_arr.len(),
            right_arr.len()
        );
    }

    match (left_arr.data_type(), right_arr.data_type()) {
        (DataType::Float64, DataType::Float64) => binary_op_scalar_or_array(
            left,
            right,
            try_binary_op_primitive(
                as_primitive_checked::<Float64Type>(&left_arr, fn_name)?,
                as_primitive_checked::<Float64Type>(&right_arr, fn_name)?,
                match op {
                    TryAddSubOp::Add => |a: f64, b: f64| Some(a + b),
                    TryAddSubOp::Subtract => |a: f64, b: f64| Some(a - b),
                },
            ),
        ),
        (DataType::Int32, DataType::Int32) => binary_op_scalar_or_array(
            left,
            right,
            try_binary_op_primitive(
                as_primitive_checked::<Int32Type>(&left_arr, fn_name)?,
                as_primitive_checked::<Int32Type>(&right_arr, fn_name)?,
                match op {
                    TryAddSubOp::Add => i32::checked_add,
                    TryAddSubOp::Subtract => i32::checked_sub,
                },
            ),
        ),
        (DataType::Int64, DataType::Int64) => binary_op_scalar_or_array(
            left,
            right,
            try_binary_op_primitive(
                as_primitive_checked::<Int64Type>(&left_arr, fn_name)?,
                as_primitive_checked::<Int64Type>(&right_arr, fn_name)?,
                match op {
                    TryAddSubOp::Add => i64::checked_add,
                    TryAddSubOp::Subtract => i64::checked_sub,
                },
            ),
        ),
        (DataType::Date32, DataType::Int32) => binary_op_scalar_or_array(
            left,
            right,
            try_binary_op::<Date32Type, Int32Type, Date32Type, _>(
                as_primitive_checked::<Date32Type>(&left_arr, fn_name)?,
                as_primitive_checked::<Int32Type>(&right_arr, fn_name)?,
                match op {
                    TryAddSubOp::Add => i32::checked_add,
                    TryAddSubOp::Subtract => i32::checked_sub,
                },
            ),
        ),
        (DataType::Int32, DataType::Date32) if op == TryAddSubOp::Add => binary_op_scalar_or_array(
            left,
            right,
            try_binary_op::<Date32Type, Int32Type, Date32Type, _>(
                as_primitive_checked::<Date32Type>(&right_arr, fn_name)?,
                as_primitive_checked::<Int32Type>(&left_arr, fn_name)?,
                i32::checked_add,
            ),
        ),
        (DataType::Date64, DataType::Int32) => binary_op_scalar_or_array(
            left,
            right,
            try_binary_op::<Date64Type, Int32Type, Date32Type, _>(
                as_primitive_checked::<Date64Type>(&left_arr, fn_name)?,
                as_primitive_checked::<Int32Type>(&right_arr, fn_name)?,
                |ms, delta| {
                    let days = ms.div_euclid(MILLIS_PER_DAY);
                    let shifted = match op {
                        TryAddSubOp::Add => days.checked_add(i64::from(delta)),
                        TryAddSubOp::Subtract => days.checked_sub(i64::from(delta)),
                    };
                    shifted.and_then(|d| i32::try_from(d).ok())
                },
            ),
        ),
        (DataType::Int32, DataType::Date64) if op == TryAddSubOp::Add => binary_op_scalar_or_array(
            left,
            right,
            try_binary_op::<Date64Type, Int32Type, Date32Type, _>(
                as_primitive_checked::<Date64Type>(&right_arr, fn_name)?,
                as_primitive_checked::<Int32Type>(&left_arr, fn_name)?,
                |ms, delta| {
                    ms.div_euclid(MILLIS_PER_DAY)
                        .checked_add(i64::from(delta))
                        .and_then(|d| i32::try_from(d).ok())
                },
            ),
        ),
        (DataType::Interval(YearMonth), DataType::Interval(YearMonth)) => {
            binary_op_scalar_or_array(
                left,
                right,
                try_op_interval_yearmonth(
                    as_primitive_checked::<IntervalYearMonthType>(&left_arr, fn_name)?,
                    as_primitive_checked::<IntervalYearMonthType>(&right_arr, fn_name)?,
                    match op {
                        TryAddSubOp::Add => i32::checked_add,
                        TryAddSubOp::Subtract => i32::checked_sub,
                    },
                ),
            )
        }
        (DataType::Interval(DayTime), DataType::Interval(DayTime)) => {
            let l = as_primitive_checked::<IntervalDayTimeType>(&left_arr, fn_name)?;
            let r = as_primitive_checked::<IntervalDayTimeType>(&right_arr, fn_name)?;
            let out = match op {
                TryAddSubOp::Add => try_add_interval_daytime(l, r),
                TryAddSubOp::Subtract => try_sub_interval_daytime(l, r),
            };
            binary_op_scalar_or_array(left, right, out)
        }
        (DataType::Interval(MonthDayNano), DataType::Interval(MonthDayNano)) => {
            let l = as_primitive_checked::<IntervalMonthDayNanoType>(&left_arr, fn_name)?;
            let r = as_primitive_checked::<IntervalMonthDayNanoType>(&right_arr, fn_name)?;
            let out = match op {
                TryAddSubOp::Add => try_add_interval_monthdaynano(l, r),
                TryAddSubOp::Subtract => try_sub_interval_monthdaynano(l, r),
            };
            binary_op_scalar_or_array(left, right, out)
        }
        (DataType::Duration(_), DataType::Duration(_)) => try_binary_duration(
            left,
            right,
            &left_arr,
            &right_arr,
            fn_name,
            match op {
                TryAddSubOp::Add => i64::checked_add,
                TryAddSubOp::Subtract => i64::checked_sub,
            },
        ),
        (l, r) => Err(unsupported_data_types_exec_err(
            fn_name,
            op.supported_types(),
            &[l.clone(), r.clone()],
        )),
    }
}

pub fn binary_op_scalar_or_array<T: ArrowPrimitiveType>(
    left: &ColumnarValue,
    right: &ColumnarValue,
    result: PrimitiveArray<T>,
) -> Result<ColumnarValue> {
    if matches!(left, ColumnarValue::Scalar(_)) && matches!(right, ColumnarValue::Scalar(_)) {
        if result.is_empty() {
            return exec_err!("cannot convert empty primitive array to scalar");
        }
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

pub fn try_op_interval_yearmonth_i32<F>(
    intervals: &PrimitiveArray<IntervalYearMonthType>,
    scalars: &PrimitiveArray<Int32Type>,
    op: F,
) -> PrimitiveArray<IntervalYearMonthType>
where
    F: Fn(i32, i32) -> Option<i32>,
{
    try_binary_op(intervals, scalars, op)
}

pub fn try_binary_op<L, R, Out, F>(
    left: &PrimitiveArray<L>,
    right: &PrimitiveArray<R>,
    op: F,
) -> PrimitiveArray<Out>
where
    L: ArrowPrimitiveType,
    R: ArrowPrimitiveType,
    Out: ArrowPrimitiveType,
    F: Fn(L::Native, R::Native) -> Option<Out::Native>,
{
    let len = left.len().min(right.len());
    let mut builder = PrimitiveBuilder::<Out>::with_capacity(len);
    for i in 0..len {
        if left.is_null(i) || right.is_null(i) {
            builder.append_null();
        } else {
            builder.append_option(op(left.value(i), right.value(i)));
        }
    }
    builder.finish()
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
    try_binary_op(left, right, op)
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
    try_binary_op(left, right, op)
}

fn duration_ticks_and_nulls<'a>(
    array: &'a ArrayRef,
    fn_name: &str,
) -> Result<(
    TimeUnit,
    &'a [i64],
    Option<&'a datafusion::arrow::buffer::NullBuffer>,
)> {
    match array.data_type() {
        DataType::Duration(TimeUnit::Second) => {
            let a = as_primitive_checked::<DurationSecondType>(array, fn_name)?;
            Ok((TimeUnit::Second, a.values().as_ref(), a.nulls()))
        }
        DataType::Duration(TimeUnit::Millisecond) => {
            let a = as_primitive_checked::<DurationMillisecondType>(array, fn_name)?;
            Ok((TimeUnit::Millisecond, a.values().as_ref(), a.nulls()))
        }
        DataType::Duration(TimeUnit::Microsecond) => {
            let a = as_primitive_checked::<DurationMicrosecondType>(array, fn_name)?;
            Ok((TimeUnit::Microsecond, a.values().as_ref(), a.nulls()))
        }
        DataType::Duration(TimeUnit::Nanosecond) => {
            let a = as_primitive_checked::<DurationNanosecondType>(array, fn_name)?;
            Ok((TimeUnit::Nanosecond, a.values().as_ref(), a.nulls()))
        }
        other => Err(unsupported_data_types_exec_err(
            fn_name,
            "Duration",
            std::slice::from_ref(other),
        )),
    }
}

fn try_binary_duration<F>(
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
    let (u1, l_vals, l_nulls) = duration_ticks_and_nulls(left_arr, fn_name)?;
    let (u2, r_vals, r_nulls) = duration_ticks_and_nulls(right_arr, fn_name)?;
    let target_unit = finer_time_unit(u1, u2);
    let l_scale = unit_scale_factor(u1, target_unit);
    let r_scale = unit_scale_factor(u2, target_unit);
    let len = l_vals.len().min(r_vals.len());

    macro_rules! build_duration {
        ($T:ty) => {{
            let mut builder = PrimitiveBuilder::<$T>::with_capacity(len);
            for i in 0..len {
                let l_null = l_nulls.is_some_and(|n| n.is_null(i));
                let r_null = r_nulls.is_some_and(|n| n.is_null(i));
                if l_null || r_null {
                    builder.append_null();
                    continue;
                }
                let (Some(&lv), Some(&rv)) = (l_vals.get(i), r_vals.get(i)) else {
                    builder.append_null();
                    continue;
                };
                let scaled = lv
                    .checked_mul(l_scale)
                    .and_then(|a| rv.checked_mul(r_scale).and_then(|b| op(a, b)));
                builder.append_option(scaled);
            }
            binary_op_scalar_or_array(left, right, builder.finish())
        }};
    }

    match target_unit {
        TimeUnit::Second => build_duration!(DurationSecondType),
        TimeUnit::Millisecond => build_duration!(DurationMillisecondType),
        TimeUnit::Microsecond => build_duration!(DurationMicrosecondType),
        TimeUnit::Nanosecond => build_duration!(DurationNanosecondType),
    }
}

pub fn try_add_interval_monthdaynano(
    l: &PrimitiveArray<IntervalMonthDayNanoType>,
    r: &PrimitiveArray<IntervalMonthDayNanoType>,
) -> PrimitiveArray<IntervalMonthDayNanoType> {
    try_binary_op_primitive(l, r, |a, b| a.checked_add(b))
}

fn try_sub_interval_monthdaynano(
    l: &PrimitiveArray<IntervalMonthDayNanoType>,
    r: &PrimitiveArray<IntervalMonthDayNanoType>,
) -> PrimitiveArray<IntervalMonthDayNanoType> {
    try_binary_op_primitive(l, r, |a, b| a.checked_sub(b))
}

fn try_add_interval_daytime(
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

fn try_sub_interval_daytime(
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

pub fn try_op_interval_monthdaynano<S, F>(
    intervals: &PrimitiveArray<IntervalMonthDayNanoType>,
    scalars: &PrimitiveArray<S>,
    op: F,
) -> PrimitiveArray<IntervalMonthDayNanoType>
where
    S: ArrowPrimitiveType,
    S::Native: Into<i64>,
    F: Fn(i64, i64) -> Option<i64>,
{
    try_binary_op(intervals, scalars, |interval, scalar| {
        let s: i64 = scalar.into();
        let months = op(i64::from(interval.months), s).and_then(|v| i32::try_from(v).ok())?;
        let days = op(i64::from(interval.days), s).and_then(|v| i32::try_from(v).ok())?;
        let nanos = op(interval.nanoseconds, s)?;
        Some(IntervalMonthDayNanoType::make_value(months, days, nanos))
    })
}

pub fn try_op_interval_monthdaynano_i32<F>(
    intervals: &PrimitiveArray<IntervalMonthDayNanoType>,
    scalars: &PrimitiveArray<Int32Type>,
    op: F,
) -> PrimitiveArray<IntervalMonthDayNanoType>
where
    F: Fn(i64, i32) -> Option<i64>,
{
    try_binary_op(intervals, scalars, |interval, scalar| {
        let months = op(i64::from(interval.months), scalar).and_then(|v| i32::try_from(v).ok())?;
        let days = op(i64::from(interval.days), scalar).and_then(|v| i32::try_from(v).ok())?;
        let nanos = op(interval.nanoseconds, scalar)?;
        Some(IntervalMonthDayNanoType::make_value(months, days, nanos))
    })
}

pub fn try_op_interval_monthdaynano_i64<F>(
    intervals: &PrimitiveArray<IntervalMonthDayNanoType>,
    scalars: &PrimitiveArray<Int64Type>,
    op: F,
) -> PrimitiveArray<IntervalMonthDayNanoType>
where
    F: Fn(i64, i64) -> Option<i64>,
{
    try_op_interval_monthdaynano(intervals, scalars, op)
}

fn div_monthdaynano_by_i64_one(
    iv: IntervalMonthDayNano,
    denom: i64,
) -> Option<IntervalMonthDayNano> {
    if denom == 0 {
        return None;
    }
    let months_out = i32::try_from(i64::from(iv.months).checked_div(denom)?).ok()?;
    let total_i128 = i128::from(iv.days)
        .checked_mul(DAY_NANOS_I128)
        .and_then(|v| v.checked_add(i128::from(iv.nanoseconds)))?;
    let q = (total_i128 as f64) / (denom as f64);
    if !q.is_finite() {
        return None;
    }
    let q_rounded = q.round();
    if q_rounded < (i128::MIN as f64) || q_rounded >= (i128::MAX as f64) {
        return None;
    }
    let q_i128 = q_rounded as i128;
    let days = i32::try_from(q_i128 / DAY_NANOS_I128).ok()?;
    let nanos = i64::try_from(q_i128 % DAY_NANOS_I128).ok()?;
    Some(IntervalMonthDayNano::new(months_out, days, nanos))
}

pub fn try_div_interval_monthdaynano<S>(
    intervals: &IntervalMonthDayNanoArray,
    divisors: &PrimitiveArray<S>,
) -> Result<IntervalMonthDayNanoArray>
where
    S: ArrowPrimitiveType,
    S::Native: Into<i64>,
{
    let len = intervals.len().max(divisors.len());
    let mut b = IntervalMonthDayNanoBuilder::with_capacity(len);
    for i in 0..len {
        let iv_is_null = i >= intervals.len() || intervals.is_null(i);
        let d_is_null = i >= divisors.len() || divisors.is_null(i);
        if iv_is_null || d_is_null {
            b.append_null();
            continue;
        }
        let iv = intervals.value(i);
        let denom: i64 = divisors.value(i).into();
        b.append_option(div_monthdaynano_by_i64_one(iv, denom));
    }
    Ok(b.finish())
}

pub fn try_div_interval_monthdaynano_i32(
    intervals: &IntervalMonthDayNanoArray,
    divisors: &Int32Array,
) -> Result<IntervalMonthDayNanoArray> {
    try_div_interval_monthdaynano(intervals, divisors)
}

pub fn try_div_interval_monthdaynano_i64(
    intervals: &IntervalMonthDayNanoArray,
    divisors: &Int64Array,
) -> Result<IntervalMonthDayNanoArray> {
    try_div_interval_monthdaynano(intervals, divisors)
}

#[cfg(test)]
mod tests {
    use super::*;

    mod tests_add {
        use datafusion::arrow::array::{Int32Array, Int64Array};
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
        use datafusion::arrow::array::{Int32Array, Int64Array};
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
