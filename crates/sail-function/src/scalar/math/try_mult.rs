// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Int32Type, Int64Type};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_functions::utils::make_scalar_function;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;

use crate::error::unsupported_data_types_exec_err;
use crate::scalar::math::utils::try_op::try_binary_op_primitive;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TryMult {
    signature: Signature,
}

impl Default for TryMult {
    fn default() -> Self {
        Self::new()
    }
}

impl TryMult {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for TryMult {
    fn name(&self) -> &str {
        "try_multiply"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `TryMultiply` is `RuntimeReplaceable`; both replacement branches declare `true`.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [left_f, right_f] = take_function_args(self.name(), args.arg_fields)?;
        let l = unwrap_dictionary_and_ree(left_f.data_type());
        let r = unwrap_dictionary_and_ree(right_f.data_type());
        let data_type = match (l, r) {
            (DataType::Int32, DataType::Int32) => DataType::Int32,
            (DataType::Int64, DataType::Int64)
            | (DataType::Int32, DataType::Int64)
            | (DataType::Int64, DataType::Int32) => DataType::Int64,
            _ => {
                return Err(unsupported_data_types_exec_err(
                    "try_multiply",
                    "Int32 or Int64",
                    &[left_f.data_type().clone(), right_f.data_type().clone()],
                ));
            }
        };
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        let [left_in, right_in] = take_function_args("try_multiply", types)?;
        let left = unwrap_dictionary_and_ree(left_in);
        let right = unwrap_dictionary_and_ree(right_in);

        match (left, right) {
            (DataType::Null, _) => Ok(vec![right.clone(), right.clone()]),
            (_, DataType::Null) => Ok(vec![left.clone(), left.clone()]),
            (DataType::Int32, DataType::Int32) | (DataType::Int64, DataType::Int64) => {
                Ok(vec![left.clone(), right.clone()])
            }
            (DataType::Int32, DataType::Int64) | (DataType::Int64, DataType::Int32) => {
                Ok(vec![DataType::Int64, DataType::Int64])
            }
            _ => Err(unsupported_data_types_exec_err(
                "try_multiply",
                "Int32 or Int64",
                types,
            )),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        make_scalar_function(try_multiply_inner, vec![])(&args.args)
    }
}

fn try_multiply_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    let [left_arr, right_arr] = take_function_args("try_multiply", args)?;

    match (left_arr.data_type(), right_arr.data_type()) {
        (DataType::Int32, DataType::Int32) => {
            let l = left_arr.as_primitive::<Int32Type>();
            let r = right_arr.as_primitive::<Int32Type>();
            Ok(Arc::new(try_binary_op_primitive(l, r, i32::checked_mul)))
        }
        (DataType::Int64, DataType::Int64) => {
            let l = left_arr.as_primitive::<Int64Type>();
            let r = right_arr.as_primitive::<Int64Type>();
            Ok(Arc::new(try_binary_op_primitive(l, r, i64::checked_mul)))
        }
        (l, r) => Err(unsupported_data_types_exec_err(
            "try_multiply",
            "Int32 or Int64",
            &[l.clone(), r.clone()],
        )),
    }
}
