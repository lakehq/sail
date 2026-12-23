// SPDX-License-Identifier: Apache-2.0

//! The `approx_top_k_estimate` scalar function.
//!
//! See [`crate::utils::approx_top_k`] for the sketch and the state format.

use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use datafusion_expr::{ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_expr_common::columnar_value::ColumnarValue;
use datafusion_expr_common::signature::{Signature, TypeSignature, Volatility};

use crate::utils::approx_top_k::{
    DEFAULT_K, build_result_array, integer_literal, item_type_from_state, read_state_array,
    result_data_type, validate_k,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ApproxTopKEstimate {
    signature: Signature,
}

impl Default for ApproxTopKEstimate {
    fn default() -> Self {
        Self::new()
    }
}

impl ApproxTopKEstimate {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(1), TypeSignature::Any(2)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for ApproxTopKEstimate {
    fn name(&self) -> &str {
        "approx_top_k_estimate"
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
        let (state, k) = match args.arg_fields {
            [state] => (state, None),
            [state, k] => (state, Some(k)),
            fields => {
                return exec_err!(
                    "approx_top_k_estimate requires 1 or 2 arguments, got {}",
                    fields.len()
                );
            }
        };
        if let Some(k) = k
            && !matches!(k.data_type(), DataType::Int32 | DataType::Int64)
        {
            return exec_err!(
                "approx_top_k_estimate requires an integer k argument, got {}",
                k.data_type()
            );
        }
        let item_type = item_type_from_state(state.data_type())?;
        Ok(Arc::new(Field::new(
            self.name(),
            result_data_type(&item_type),
            state.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs { args, .. } = args;
        let k = match args.get(1) {
            None => DEFAULT_K,
            Some(ColumnarValue::Scalar(value)) => integer_literal(value, self.name(), "k")?,
            Some(ColumnarValue::Array(_)) => {
                return exec_err!("approx_top_k_estimate requires k to be a constant");
            }
        };
        validate_k(k, self.name())?;
        let k_usize = usize::try_from(k).unwrap_or(usize::MAX);
        let Some(state) = args.first() else {
            return exec_err!("approx_top_k_estimate requires at least 1 argument");
        };
        // A scalar state is evaluated once, not once per row of the batch.
        let array: ArrayRef = match state {
            ColumnarValue::Scalar(value) => value.to_array_of_size(1)?,
            ColumnarValue::Array(array) => Arc::clone(array),
        };
        let item_type = item_type_from_state(array.data_type())?;
        let mut rows = Vec::with_capacity(array.len());
        for sketch in read_state_array(&array)? {
            rows.push(match sketch? {
                None => None,
                Some(sketch) => {
                    if k > sketch.max_items_tracked() {
                        return exec_err!(
                            "approx_top_k_estimate: maxItemsTracked ({}) must not be less than \
                             k ({k})",
                            sketch.max_items_tracked()
                        );
                    }
                    Some(sketch.top_k(k_usize))
                }
            });
        }
        let result = build_result_array(&item_type, &rows)?;
        match state {
            ColumnarValue::Scalar(_) => Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?)),
            ColumnarValue::Array(_) => Ok(ColumnarValue::Array(result)),
        }
    }
}
