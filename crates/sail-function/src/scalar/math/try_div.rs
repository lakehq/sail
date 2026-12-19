// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{Array, AsArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int32Type, Int64Type};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use crate::error::{invalid_arg_count_exec_err, unsupported_data_types_exec_err};
use crate::scalar::math::utils::try_op::{binary_op_scalar_or_array, try_binary_op_to_float64};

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
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [left_f, right_f] = take_function_args(self.name(), args.arg_fields)?;
        let l = unwrap_dictionary_and_ree(left_f.data_type());
        let r = unwrap_dictionary_and_ree(right_f.data_type());
        let data_type = match (l, r) {
            (DataType::Int32, DataType::Int32)
            | (DataType::Int64, DataType::Int64)
            | (DataType::Int32, DataType::Int64)
            | (DataType::Int64, DataType::Int32) => DataType::Float64,
            _ => {
                return Err(unsupported_data_types_exec_err(
                    "try_divide",
                    "Int32 or Int64",
                    &[left_f.data_type().clone(), right_f.data_type().clone()],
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

        let len = match (left, right) {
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
                let result = try_binary_op_to_float64::<Int32Type, _>(l, r, |a, b| {
                    if b == 0 {
                        None
                    } else {
                        Some(f64::from(a) / f64::from(b))
                    }
                });
                binary_op_scalar_or_array(left, right, result)
            }
            (DataType::Int64, DataType::Int64) => {
                let l = left_arr.as_primitive::<Int64Type>();
                let r = right_arr.as_primitive::<Int64Type>();
                let result = try_binary_op_to_float64::<Int64Type, _>(l, r, |a, b| {
                    if b == 0 {
                        None
                    } else {
                        Some(a as f64 / b as f64)
                    }
                });
                binary_op_scalar_or_array(left, right, result)
            }
            (l, r) => Err(unsupported_data_types_exec_err(
                "try_divide",
                "Int32 or Int64",
                &[l.clone(), r.clone()],
            )),
        }
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [left_in, right_in] = take_function_args("try_divide", types)?;
        let left = unwrap_dictionary_and_ree(left_in);
        let right = unwrap_dictionary_and_ree(right_in);

        if *left == DataType::Null {
            return Ok(vec![right.clone(), right.clone()]);
        } else if *right == DataType::Null {
            return Ok(vec![left.clone(), left.clone()]);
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
            "Int32 or Int64",
            types,
        ))
    }
}
