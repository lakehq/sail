// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::IntervalUnit::{DayTime, MonthDayNano, YearMonth};
use datafusion::arrow::datatypes::{
    DataType, Date32Type, FieldRef, Int32Type, Int64Type, IntervalDayTimeType,
    IntervalMonthDayNanoType, IntervalYearMonthType,
};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_types_exec_err};
use crate::scalar::math::utils::try_op::{
    as_primitive_checked, binary_op_scalar_or_array, finer_time_unit, is_small_date_offset_int,
    try_add_interval_daytime, try_add_interval_monthdaynano, try_binary_duration,
    try_binary_op_date32_i32, try_binary_op_primitive, try_op_interval_yearmonth,
    try_op_return_field,
};

const SUPPORTED_TYPES: &str = "Int32, Int64, Date32 + Int, Duration, or Interval";

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TryAdd {
    signature: Signature,
}

impl Default for TryAdd {
    fn default() -> Self {
        Self::new()
    }
}

impl TryAdd {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for TryAdd {
    fn name(&self) -> &str {
        "try_add"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `TryAdd` is `RuntimeReplaceable`; both replacement branches declare `true`.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [left_f, right_f] = take_function_args(self.name(), args.arg_fields)?;
        let l = unwrap_dictionary_and_ree(left_f.data_type());
        let r = unwrap_dictionary_and_ree(right_f.data_type());
        let data_type = match (l, r) {
            (DataType::Null, DataType::Null)
            | (DataType::Int32, DataType::Int32 | DataType::Null)
            | (DataType::Null, DataType::Int32) => DataType::Int32,
            (DataType::Int64, DataType::Int64 | DataType::Int32 | DataType::Null)
            | (DataType::Int32 | DataType::Null, DataType::Int64) => DataType::Int64,
            (DataType::Date32, other) | (other, DataType::Date32)
                if is_small_date_offset_int(other) || other.is_null() =>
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
                    "try_add",
                    SUPPORTED_TYPES,
                    &[left_f.data_type().clone(), right_f.data_type().clone()],
                ));
            }
        };
        try_op_return_field(self.name(), data_type, &args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [left, right] = args.args.as_slice() else {
            return Err(invalid_arg_count_exec_err(
                "spark_try_add",
                (2, 2),
                args.args.len(),
            ));
        };
        let len = match (left, right) {
            (ColumnarValue::Array(arr), _) | (_, ColumnarValue::Array(arr)) => arr.len(),
            (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_)) => 1,
        };
        let left_arr = left.to_array(len)?;
        let right_arr = right.to_array(len)?;

        match (left_arr.data_type(), right_arr.data_type()) {
            (DataType::Int32, DataType::Int32) => binary_op_scalar_or_array(
                left,
                right,
                try_binary_op_primitive(
                    as_primitive_checked::<Int32Type>(&left_arr, "spark_try_add")?,
                    as_primitive_checked::<Int32Type>(&right_arr, "spark_try_add")?,
                    i32::checked_add,
                ),
            ),
            (DataType::Int64, DataType::Int64) => binary_op_scalar_or_array(
                left,
                right,
                try_binary_op_primitive(
                    as_primitive_checked::<Int64Type>(&left_arr, "spark_try_add")?,
                    as_primitive_checked::<Int64Type>(&right_arr, "spark_try_add")?,
                    i64::checked_add,
                ),
            ),
            (DataType::Date32, DataType::Int32) => binary_op_scalar_or_array(
                left,
                right,
                try_binary_op_date32_i32(
                    as_primitive_checked::<Date32Type>(&left_arr, "spark_try_add")?,
                    as_primitive_checked::<Int32Type>(&right_arr, "spark_try_add")?,
                    i32::checked_add,
                ),
            ),
            (DataType::Int32, DataType::Date32) => binary_op_scalar_or_array(
                left,
                right,
                try_binary_op_date32_i32(
                    as_primitive_checked::<Date32Type>(&right_arr, "spark_try_add")?,
                    as_primitive_checked::<Int32Type>(&left_arr, "spark_try_add")?,
                    i32::checked_add,
                ),
            ),
            (DataType::Interval(YearMonth), DataType::Interval(YearMonth)) => {
                binary_op_scalar_or_array(
                    left,
                    right,
                    try_op_interval_yearmonth(
                        as_primitive_checked::<IntervalYearMonthType>(&left_arr, "spark_try_add")?,
                        as_primitive_checked::<IntervalYearMonthType>(&right_arr, "spark_try_add")?,
                        i32::checked_add,
                    ),
                )
            }
            (DataType::Interval(DayTime), DataType::Interval(DayTime)) => {
                binary_op_scalar_or_array(
                    left,
                    right,
                    try_add_interval_daytime(
                        as_primitive_checked::<IntervalDayTimeType>(&left_arr, "spark_try_add")?,
                        as_primitive_checked::<IntervalDayTimeType>(&right_arr, "spark_try_add")?,
                    ),
                )
            }
            (DataType::Interval(MonthDayNano), DataType::Interval(MonthDayNano)) => {
                binary_op_scalar_or_array(
                    left,
                    right,
                    try_add_interval_monthdaynano(
                        as_primitive_checked::<IntervalMonthDayNanoType>(
                            &left_arr,
                            "spark_try_add",
                        )?,
                        as_primitive_checked::<IntervalMonthDayNanoType>(
                            &right_arr,
                            "spark_try_add",
                        )?,
                    ),
                )
            }
            (DataType::Duration(_), DataType::Duration(_)) => try_binary_duration(
                left,
                right,
                &left_arr,
                &right_arr,
                "spark_try_add",
                i64::checked_add,
            ),
            (l, r) => Err(unsupported_data_types_exec_err(
                "spark_try_add",
                SUPPORTED_TYPES,
                &[l.clone(), r.clone()],
            )),
        }
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [left_in, right_in] = take_function_args("spark_try_add", types)?;
        let left = unwrap_dictionary_and_ree(left_in);
        let right = unwrap_dictionary_and_ree(right_in);

        match (left, right) {
            (DataType::Null, DataType::Null) => Ok(vec![DataType::Int32, DataType::Int32]),
            (DataType::Date32, DataType::Null) => Ok(vec![DataType::Date32, DataType::Int32]),
            (DataType::Null, DataType::Date32) => Ok(vec![DataType::Int32, DataType::Date32]),
            (DataType::Null, t) | (t, DataType::Null)
                if matches!(
                    t,
                    DataType::Int32
                        | DataType::Int64
                        | DataType::Interval(YearMonth | DayTime | MonthDayNano)
                        | DataType::Duration(_)
                ) =>
            {
                Ok(vec![t.clone(), t.clone()])
            }
            (DataType::Int32, DataType::Int32)
            | (DataType::Int64, DataType::Int64)
            | (DataType::Interval(YearMonth), DataType::Interval(YearMonth))
            | (DataType::Interval(DayTime), DataType::Interval(DayTime))
            | (DataType::Interval(MonthDayNano), DataType::Interval(MonthDayNano)) => {
                Ok(vec![left.clone(), right.clone()])
            }
            (DataType::Int32, DataType::Int64) | (DataType::Int64, DataType::Int32) => {
                Ok(vec![DataType::Int64, DataType::Int64])
            }
            (DataType::Date32, other) if is_small_date_offset_int(other) => {
                Ok(vec![DataType::Date32, DataType::Int32])
            }
            (other, DataType::Date32) if is_small_date_offset_int(other) => {
                Ok(vec![DataType::Int32, DataType::Date32])
            }
            (DataType::Duration(u1), DataType::Duration(u2)) => {
                let u = finer_time_unit(*u1, *u2);
                Ok(vec![DataType::Duration(u), DataType::Duration(u)])
            }
            _ => Err(unsupported_data_types_exec_err(
                "spark_try_add",
                SUPPORTED_TYPES,
                types,
            )),
        }
    }
}
