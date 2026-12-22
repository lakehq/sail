// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion_common::{Result, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use crate::scalar::math::utils::try_op::{
    TryAddSubOp, try_add_sub_coerce_types, try_add_sub_invoke, try_add_sub_return_field,
};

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
        try_add_sub_return_field(TryAddSubOp::Subtract, self.name(), &args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        try_add_sub_invoke(TryAddSubOp::Subtract, "spark_try_subtract", &args)
    }

    fn coerce_types(&self, types: &[DataType]) -> Result<Vec<DataType>> {
        try_add_sub_coerce_types(TryAddSubOp::Subtract, "spark_try_subtract", types)
    }
}
