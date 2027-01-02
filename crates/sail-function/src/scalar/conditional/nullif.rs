// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{Array, AsArray, BooleanArray};
use arrow::compute::cast_with_options;
use arrow::compute::kernels::nullif::nullif;
use arrow::datatypes::{DataType, FieldRef};
use datafusion_common::format::DEFAULT_CAST_OPTIONS;
use datafusion_common::{Result, exec_datafusion_err, exec_err};
use datafusion_expr::expr::{HigherOrderFunction, Lambda};
use datafusion_expr::{
    ColumnarValue, Expr, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature,
    HigherOrderUDF, HigherOrderUDFImpl, LambdaParametersProgress, ValueOrLambda, Volatility,
};
use sail_common_datafusion::array::encoding::unpack_encoded_array;

use crate::scalar::utils::lambda::value_lambda_pair;

/// Evaluates `value` once and passes it into `predicate` (mirroring Spark's `With(left)` for
/// `NULLIF`), returning `NULL` wherever `predicate(value)` evaluates to `true` and preserving
/// `value`'s exact type.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct NullIfOnce {
    signature: HigherOrderSignature,
}

impl Default for NullIfOnce {
    fn default() -> Self {
        Self::new()
    }
}

impl NullIfOnce {
    pub fn new() -> Self {
        Self {
            signature: HigherOrderSignature::any(2, Volatility::Immutable),
        }
    }

    /// Builds `nullif_once(value, param_name -> predicate)`.
    pub fn call(value: Expr, param_name: String, predicate: Expr) -> Expr {
        let lambda = Expr::Lambda(Lambda::new(vec![param_name], predicate));
        Expr::HigherOrderFunction(HigherOrderFunction::new(
            Arc::new(HigherOrderUDF::new_from_impl(Self::new())),
            vec![value, lambda],
        ))
    }
}

fn nullif_return_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::RunEndEncoded(re, v) if !v.is_nullable() => DataType::RunEndEncoded(
            Arc::clone(re),
            Arc::new(v.as_ref().clone().with_nullable(true)),
        ),
        other => other.clone(),
    }
}

impl HigherOrderUDFImpl for NullIfOnce {
    fn name(&self) -> &str {
        "nullif_once"
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
    ) -> Result<LambdaParametersProgress> {
        let (value, _lambda) = value_lambda_pair(self.name(), fields)?;
        Ok(LambdaParametersProgress::Complete(vec![vec![Arc::clone(
            value,
        )]]))
    }

    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        let (value, _lambda) = value_lambda_pair(self.name(), args.arg_fields)?;
        let return_type = nullif_return_type(value.data_type());
        Ok(Arc::new(
            value
                .as_ref()
                .clone()
                .with_name(self.name())
                .with_data_type(return_type)
                .with_nullable(true),
        ))
    }

    fn clear_null_values(&self) -> bool {
        false
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        let (value, lambda) = value_lambda_pair(self.name(), &args.args)?;
        let number_rows = args.number_rows;
        let value_array = value.to_array(number_rows)?;
        let param_array = Arc::clone(&value_array);
        let predicate = lambda
            .evaluate(&[&|| Ok(Arc::clone(&param_array))], |arrays| {
                Ok(arrays.to_vec())
            })?
            .into_array(number_rows)?;
        let predicate = unpack_encoded_array(&predicate)?;
        let pred_bool = match predicate.data_type() {
            DataType::Boolean => predicate
                .as_boolean_opt()
                .ok_or_else(|| exec_datafusion_err!("nullif_once expected a boolean predicate"))?
                .clone(),
            DataType::Null => BooleanArray::new_null(number_rows),
            other => {
                return exec_err!("nullif_once expected a boolean predicate, got {other:?}");
            }
        };
        let value_array = if value_array.data_type() != args.return_type() {
            cast_with_options(
                value_array.as_ref(),
                args.return_type(),
                &DEFAULT_CAST_OPTIONS,
            )?
        } else {
            value_array
        };
        let result = nullif(value_array.as_ref(), &pred_bool)?;
        Ok(ColumnarValue::Array(result))
    }
}
