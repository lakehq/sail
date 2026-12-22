// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::IntervalUnit::{MonthDayNano, YearMonth};
use datafusion::arrow::datatypes::{
    DataType, Field, FieldRef, Float64Type, Int32Type, Int64Type, IntervalMonthDayNanoType,
    IntervalYearMonthType,
};
use datafusion_common::{Result, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_types_exec_err};
use crate::scalar::math::utils::try_op::{
    binary_op_scalar_or_array, try_binary_op, try_div_interval_monthdaynano,
    try_op_interval_monthdaynano,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TryDiv {
    signature: Signature,
}

impl Default for TryDiv {
    fn default() -> Self {
        Self::new()
    }
}

impl TryDiv {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for TryDiv {
    fn name(&self) -> &str {
        "try_divide"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `TryDivide` is `RuntimeReplaceable`; both replacement branches declare `true`.
    /// numeric  <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/arithmetic.scala#L236>
    /// fallback <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/TryEval.scala#L50>
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let arg_types = args
            .arg_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect::<Vec<_>>();
        let data_type = match arg_types.as_slice() {
            [DataType::Int32, DataType::Int32]
            | [DataType::Int64, DataType::Int64]
            | [DataType::Int32, DataType::Int64]
            | [DataType::Int64, DataType::Int32] => DataType::Float64,
            [DataType::Interval(YearMonth), DataType::Int32] => DataType::Interval(YearMonth),
            [DataType::Interval(MonthDayNano), DataType::Int32]
            | [DataType::Interval(MonthDayNano), DataType::Int64] => {
                DataType::Interval(MonthDayNano)
            }
            _ => {
                return Err(unsupported_data_types_exec_err(
                    "try_divide",
                    "Int32, Int64 or Interval(YearMonth|MonthDayNano)",
                    &arg_types,
                ));
            }
        };
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { args, .. } = args;
        let [left, right] = args.as_slice() else {
            return Err(invalid_arg_count_exec_err("try_divide", (2, 2), args.len()));
        };

        let len = match (&left, &right) {
            (ColumnarValue::Array(arr), _) => arr.len(),
            (_, ColumnarValue::Array(arr)) => arr.len(),
            (ColumnarValue::Scalar(_), ColumnarValue::Scalar(_)) => 1,
        };

        let left_arr = match left {
            ColumnarValue::Array(arr) => arr.clone(),
            ColumnarValue::Scalar(scalar) => scalar.to_array_of_size(len)?,
        };

        let right_arr = match right {
            ColumnarValue::Array(arr) => arr.clone(),
            ColumnarValue::Scalar(scalar) => scalar.to_array_of_size(len)?,
        };

        match (left_arr.data_type(), right_arr.data_type()) {
            (DataType::Int32, DataType::Int32) => {
                let l = left_arr.as_primitive::<Int32Type>();
                let r = right_arr.as_primitive::<Int32Type>();
                let result = try_binary_op::<Int32Type, Int32Type, Float64Type, _>(l, r, |a, b| {
                    (b != 0).then(|| a as f64 / b as f64)
                });
                binary_op_scalar_or_array(left, right, result)
            }
            (DataType::Int64, DataType::Int64) => {
                let l = left_arr.as_primitive::<Int64Type>();
                let r = right_arr.as_primitive::<Int64Type>();
                let result = try_binary_op::<Int64Type, Int64Type, Float64Type, _>(l, r, |a, b| {
                    (b != 0).then(|| a as f64 / b as f64)
                });

                binary_op_scalar_or_array(left, right, result)
            }
            (DataType::Interval(YearMonth), DataType::Int32) => {
                let l = left_arr.as_primitive::<IntervalYearMonthType>();
                let r = right_arr.as_primitive::<Int32Type>();
                let result = try_binary_op::<
                    IntervalYearMonthType,
                    Int32Type,
                    IntervalYearMonthType,
                    _,
                >(l, r, i32::checked_div);
                binary_op_scalar_or_array(left, right, result)
            }
            (DataType::Int32, DataType::Interval(MonthDayNano)) => {
                let l = left_arr.as_primitive::<Int32Type>();
                let r = right_arr.as_primitive::<IntervalMonthDayNanoType>();
                let result = try_op_interval_monthdaynano(r, l, i64::checked_div);

                binary_op_scalar_or_array(left, right, result)
            }
            (DataType::Interval(MonthDayNano), DataType::Int32) => {
                let l = left_arr.as_primitive::<IntervalMonthDayNanoType>();
                let r = right_arr.as_primitive::<Int32Type>();
                let out = try_div_interval_monthdaynano(l, r)?;
                binary_op_scalar_or_array(left, right, out)
            }
            (DataType::Interval(MonthDayNano), DataType::Int64) => {
                let l = left_arr.as_primitive::<IntervalMonthDayNanoType>();
                let r = right_arr.as_primitive::<Int64Type>();
                let out = try_div_interval_monthdaynano(l, r)?;
                binary_op_scalar_or_array(left, right, out)
            }
            (l, r) => Err(unsupported_data_types_exec_err(
                "try_divide",
                "Int32, Int64 or Interval(YearMonth) / Int32",
                &[l.clone(), r.clone()],
            )),
        }
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        if types.len() != 2 {
            return Err(invalid_arg_count_exec_err(
                "try_divide",
                (2, 2),
                types.len(),
            ));
        }

        let left = &types[0];
        let right = &types[1];

        if *left == DataType::Null {
            return Ok(vec![right.clone(), right.clone()]);
        } else if *right == DataType::Null {
            return Ok(vec![left.clone(), left.clone()]);
        }

        if matches!(
            (left, right),
            (DataType::Interval(YearMonth), DataType::Int32)
                | (DataType::Int32, DataType::Interval(YearMonth))
        ) {
            return Ok(vec![DataType::Interval(YearMonth), DataType::Int32]);
        }

        if matches!(
            (left, right),
            (DataType::Interval(MonthDayNano), DataType::Int32)
                | (DataType::Int32, DataType::Interval(MonthDayNano))
        ) {
            return Ok(vec![DataType::Interval(MonthDayNano), DataType::Int32]);
        }
        if matches!(
            (left, right),
            (DataType::Interval(MonthDayNano), DataType::Int64)
                | (DataType::Int64, DataType::Interval(MonthDayNano))
        ) {
            return Ok(vec![DataType::Interval(MonthDayNano), DataType::Int64]);
        }
        if matches!(
            (left, right),
            (DataType::Int32, DataType::Int32)
                | (DataType::Int64, DataType::Int64)
                | (DataType::Int32, DataType::Int64)
                | (DataType::Int64, DataType::Int32)
        ) {
            if *left == DataType::Int64 || *right == DataType::Int64 {
                return Ok(vec![DataType::Int64, DataType::Int64]);
            } else {
                return Ok(vec![DataType::Int32, DataType::Int32]);
            }
        }

        Err(unsupported_data_types_exec_err(
            "try_divide",
            "Int32, Int64 or Interval(YearMonth) / Int32",
            types,
        ))
    }
}
