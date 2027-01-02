// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion::functions::unicode::reverse::ReverseFunc;
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_functions_nested::reverse::array_reverse_inner;
use sail_common_datafusion::metadata::field_with_type_metadata;
use sail_common_datafusion::udf::relabel_columnar_to_type;

use crate::scalar::utils::make_scalar_function;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Reverse {
    signature: Signature,
}

impl Default for Reverse {
    fn default() -> Self {
        Self::new()
    }
}

impl Reverse {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for Reverse {
    fn name(&self) -> &str {
        "spark_reverse"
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
        let [arg] = take_function_args(self.name(), args.arg_fields)?;
        let nullable = arg.is_nullable() || arg.data_type().is_null();
        Ok(Arc::new(field_with_type_metadata(
            self.name(),
            arg.as_ref(),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [arg] = args.args.as_slice() else {
            return exec_err!("array_reverse needs one argument");
        };
        match arg.data_type() {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                ReverseFunc::new().invoke_with_args(args)
            }
            _ => {
                let return_type = args.return_field.data_type().clone();
                let out = make_scalar_function(array_reverse_inner)(&args.args)?;
                relabel_columnar_to_type(out, &return_type)
            }
        }
    }
}
