// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::IntervalUnit::{DayTime, MonthDayNano, YearMonth};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType,
    DurationSecondType, FieldRef, Int32Type, Int64Type, IntervalDayTimeType,
    IntervalMonthDayNanoType, IntervalYearMonthType, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_types_exec_err};
use crate::scalar::math::utils::try_op::{
    binary_op_scalar_or_array, try_binary_op_date32_i32, try_binary_op_primitive,
    try_op_date32_interval_yearmonth, try_op_date32_monthdaynano, try_op_interval_yearmonth,
    try_op_return_field, try_op_timestamp_duration, try_sub_interval_daytime,
    try_sub_interval_monthdaynano,
};

fn finer_time_unit(u1: TimeUnit, u2: TimeUnit) -> TimeUnit {
    let rank = |u: TimeUnit| match u {
        TimeUnit::Second => 0_u8,
        TimeUnit::Millisecond => 1,
        TimeUnit::Microsecond => 2,
        TimeUnit::Nanosecond => 3,
    };
    if rank(u1) >= rank(u2) { u1 } else { u2 }
}

fn is_small_date_offset_int(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::UInt8 | DataType::UInt16
    )
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TrySubtract {
    signature: Signature,
}

impl Default for TrySubtract {
    fn default() -> Self {
        Self::new()
    }
}

impl TrySubtract {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for TrySubtract {
    fn name(&self) -> &str {
        "try_subtract"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `TrySubtract` is `RuntimeReplaceable`; both replacement branches declare `true`.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [left_f, right_f] = take_function_args(self.name(), args.arg_fields)?;
        let l = unwrap_dictionary_and_ree(left_f.data_type());
        let r = unwrap_dictionary_and_ree(right_f.data_type());
        let data_type = match (l, r) {
            (DataType::Int32, DataType::Int32) => DataType::Int32,
            (DataType::Int64, DataType::Int64)
            | (DataType::Int32, DataType::Int64)
            | (DataType::Int64, DataType::Int32) => DataType::Int64,
            (DataType::Date32, other)
                if is_small_date_offset_int(other)
                    || matches!(
                        other,
                        DataType::Interval(YearMonth | MonthDayNano) | DataType::Null
                    ) =>
            {
                DataType::Date32
            }
            (DataType::Interval(YearMonth), DataType::Interval(YearMonth) | DataType::Null)
            | (DataType::Null, DataType::Interval(YearMonth)) => DataType::Interval(YearMonth),
            (DataType::Interval(DayTime), DataType::Interval(DayTime) | DataType::Null)
            | (DataType::Null, DataType::Interval(DayTime)) => DataType::Interval(DayTime),
            (
                DataType::Interval(MonthDayNano),
                DataType::Interval(MonthDayNano) | DataType::Null,
            )
            | (DataType::Null, DataType::Interval(MonthDayNano)) => {
                DataType::Interval(MonthDayNano)
            }
            (DataType::Duration(u1), DataType::Duration(u2)) => {
                DataType::Duration(finer_time_unit(*u1, *u2))
            }
            (DataType::Duration(u), DataType::Null) | (DataType::Null, DataType::Duration(u)) => {
                DataType::Duration(*u)
            }
            (DataType::Timestamp(u1, tz), DataType::Duration(u2)) => {
                DataType::Timestamp(finer_time_unit(*u1, *u2), tz.clone())
            }
            _ => {
                return Err(unsupported_data_types_exec_err(
                    "try_subtract",
                    "Int32, Int64, Date32, Duration, Interval, or Timestamp - Duration",
                    &[left_f.data_type().clone(), right_f.data_type().clone()],
                ));
            }
        };
        try_op_return_field(self.name(), data_type, &args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { args, .. } = args;

        let [left, right] = args.as_slice() else {
            return Err(invalid_arg_count_exec_err(
                "spark_try_subtract",
                (2, 2),
                args.len(),
            ));
        };

        let len = match (left, right) {
            (ColumnarValue::Array(arr), _) => arr.len(),
            (_, ColumnarValue::Array(arr)) => arr.len(),
            _ => 1,
        };

        let left_arr = match left {
            ColumnarValue::Array(arr) => arr.clone(),
            ColumnarValue::Scalar(s) => s.to_array_of_size(len)?,
        };

        let right_arr = match right {
            ColumnarValue::Array(arr) => arr.clone(),
            ColumnarValue::Scalar(s) => s.to_array_of_size(len)?,
        };

        match (left_arr.data_type(), right_arr.data_type()) {
            (DataType::Int32, DataType::Int32) => {
                let l = left_arr.as_primitive::<Int32Type>();
                let r = right_arr.as_primitive::<Int32Type>();
                binary_op_scalar_or_array(
                    left,
                    right,
                    try_binary_op_primitive(l, r, i32::checked_sub),
                )
            }
            (DataType::Int64, DataType::Int64) => {
                let l = left_arr.as_primitive::<Int64Type>();
                let r = right_arr.as_primitive::<Int64Type>();
                binary_op_scalar_or_array(
                    left,
                    right,
                    try_binary_op_primitive(l, r, i64::checked_sub),
                )
            }
            (DataType::Date32, DataType::Int32) => {
                let l = left_arr.as_primitive::<Date32Type>();
                let r = right_arr.as_primitive::<Int32Type>();
                binary_op_scalar_or_array(
                    left,
                    right,
                    try_binary_op_date32_i32(l, r, i32::checked_sub),
                )
            }
            (DataType::Date32, DataType::Interval(YearMonth)) => {
                let l = left_arr.as_primitive::<Date32Type>();
                let r = right_arr.as_primitive::<IntervalYearMonthType>();
                binary_op_scalar_or_array(left, right, try_op_date32_interval_yearmonth(l, r, true))
            }
            (DataType::Date32, DataType::Interval(MonthDayNano)) => {
                let l = left_arr.as_primitive::<Date32Type>();
                let r = right_arr.as_primitive::<IntervalMonthDayNanoType>();
                binary_op_scalar_or_array(left, right, try_op_date32_monthdaynano(l, r, true))
            }
            (DataType::Interval(YearMonth), DataType::Interval(YearMonth)) => {
                let l = left_arr.as_primitive::<IntervalYearMonthType>();
                let r = right_arr.as_primitive::<IntervalYearMonthType>();
                binary_op_scalar_or_array(
                    left,
                    right,
                    try_op_interval_yearmonth(l, r, i32::checked_sub),
                )
            }
            (DataType::Interval(DayTime), DataType::Interval(DayTime)) => {
                let l = left_arr.as_primitive::<IntervalDayTimeType>();
                let r = right_arr.as_primitive::<IntervalDayTimeType>();
                binary_op_scalar_or_array(left, right, try_sub_interval_daytime(l, r))
            }
            (DataType::Interval(MonthDayNano), DataType::Interval(MonthDayNano)) => {
                let l = left_arr.as_primitive::<IntervalMonthDayNanoType>();
                let r = right_arr.as_primitive::<IntervalMonthDayNanoType>();
                binary_op_scalar_or_array(left, right, try_sub_interval_monthdaynano(l, r))
            }
            (DataType::Duration(TimeUnit::Second), DataType::Duration(TimeUnit::Second)) => {
                let l = left_arr.as_primitive::<DurationSecondType>();
                let r = right_arr.as_primitive::<DurationSecondType>();
                binary_op_scalar_or_array(
                    left,
                    right,
                    try_binary_op_primitive(l, r, i64::checked_sub),
                )
            }
            (
                DataType::Duration(TimeUnit::Millisecond),
                DataType::Duration(TimeUnit::Millisecond),
            ) => {
                let l = left_arr.as_primitive::<DurationMillisecondType>();
                let r = right_arr.as_primitive::<DurationMillisecondType>();
                binary_op_scalar_or_array(
                    left,
                    right,
                    try_binary_op_primitive(l, r, i64::checked_sub),
                )
            }
            (
                DataType::Duration(TimeUnit::Microsecond),
                DataType::Duration(TimeUnit::Microsecond),
            ) => {
                let l = left_arr.as_primitive::<DurationMicrosecondType>();
                let r = right_arr.as_primitive::<DurationMicrosecondType>();
                binary_op_scalar_or_array(
                    left,
                    right,
                    try_binary_op_primitive(l, r, i64::checked_sub),
                )
            }
            (
                DataType::Duration(TimeUnit::Nanosecond),
                DataType::Duration(TimeUnit::Nanosecond),
            ) => {
                let l = left_arr.as_primitive::<DurationNanosecondType>();
                let r = right_arr.as_primitive::<DurationNanosecondType>();
                binary_op_scalar_or_array(
                    left,
                    right,
                    try_binary_op_primitive(l, r, i64::checked_sub),
                )
            }
            (DataType::Timestamp(TimeUnit::Second, tz), DataType::Duration(TimeUnit::Second)) => {
                let l = left_arr.as_primitive::<TimestampSecondType>();
                let r = right_arr.as_primitive::<DurationSecondType>();
                binary_op_scalar_or_array(
                    left,
                    right,
                    try_op_timestamp_duration(l, r, tz.clone(), i64::checked_sub),
                )
            }
            (
                DataType::Timestamp(TimeUnit::Millisecond, tz),
                DataType::Duration(TimeUnit::Millisecond),
            ) => {
                let l = left_arr.as_primitive::<TimestampMillisecondType>();
                let r = right_arr.as_primitive::<DurationMillisecondType>();
                binary_op_scalar_or_array(
                    left,
                    right,
                    try_op_timestamp_duration(l, r, tz.clone(), i64::checked_sub),
                )
            }
            (
                DataType::Timestamp(TimeUnit::Microsecond, tz),
                DataType::Duration(TimeUnit::Microsecond),
            ) => {
                let l = left_arr.as_primitive::<TimestampMicrosecondType>();
                let r = right_arr.as_primitive::<DurationMicrosecondType>();
                binary_op_scalar_or_array(
                    left,
                    right,
                    try_op_timestamp_duration(l, r, tz.clone(), i64::checked_sub),
                )
            }
            (
                DataType::Timestamp(TimeUnit::Nanosecond, tz),
                DataType::Duration(TimeUnit::Nanosecond),
            ) => {
                let l = left_arr.as_primitive::<TimestampNanosecondType>();
                let r = right_arr.as_primitive::<DurationNanosecondType>();
                binary_op_scalar_or_array(
                    left,
                    right,
                    try_op_timestamp_duration(l, r, tz.clone(), i64::checked_sub),
                )
            }
            (l, r) => Err(unsupported_data_types_exec_err(
                "spark_try_subtract",
                "Int32, Int64, Date32, Duration, Interval, or Timestamp - Duration",
                &[l.clone(), r.clone()],
            )),
        }
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [left_in, right_in] = take_function_args("spark_try_subtract", types)?;
        let left = unwrap_dictionary_and_ree(left_in);
        let right = unwrap_dictionary_and_ree(right_in);

        if *left == DataType::Null {
            return Ok(vec![right.clone(), right.clone()]);
        } else if *right == DataType::Null {
            return Ok(vec![left.clone(), left.clone()]);
        }

        match (left, right) {
            (DataType::Int32, DataType::Int32) | (DataType::Int64, DataType::Int64) => {
                Ok(vec![left.clone(), right.clone()])
            }
            (DataType::Int32, DataType::Int64) | (DataType::Int64, DataType::Int32) => {
                Ok(vec![DataType::Int64, DataType::Int64])
            }
            (DataType::Date32, other) if is_small_date_offset_int(other) => {
                Ok(vec![DataType::Date32, DataType::Int32])
            }
            (DataType::Date32, DataType::Interval(YearMonth | MonthDayNano))
            | (DataType::Interval(YearMonth), DataType::Interval(YearMonth))
            | (DataType::Interval(DayTime), DataType::Interval(DayTime))
            | (DataType::Interval(MonthDayNano), DataType::Interval(MonthDayNano)) => {
                Ok(vec![left.clone(), right.clone()])
            }
            (DataType::Duration(u1), DataType::Duration(u2)) => {
                let u = finer_time_unit(*u1, *u2);
                Ok(vec![DataType::Duration(u), DataType::Duration(u)])
            }
            (DataType::Timestamp(u1, tz), DataType::Duration(u2)) => {
                let u = finer_time_unit(*u1, *u2);
                Ok(vec![
                    DataType::Timestamp(u, tz.clone()),
                    DataType::Duration(u),
                ])
            }
            _ => Err(unsupported_data_types_exec_err(
                "spark_try_subtract",
                "Int32, Int64, Date32, Duration, Interval, or Timestamp - Duration",
                types,
            )),
        }
    }
}
