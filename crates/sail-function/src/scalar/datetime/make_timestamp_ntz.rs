// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use crate::scalar::datetime::make_timestamp::MakeTimestamp;

/// Legacy `MakeTimestampNtz` (`tag 21`), delegating directly to `MakeTimestamp` (`tag 132`)
/// until `tag 21` is retired in `M6`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MakeTimestampNtz {
    signature: Signature,
    is_try: bool,
}

impl MakeTimestampNtz {
    pub fn new(is_try: bool) -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
            is_try,
        }
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }

    fn delegate_for_arity(&self, arity: usize) -> MakeTimestamp {
        let is_ltz = matches!(arity, 3 | 7);
        MakeTimestamp::new(None, is_ltz, !self.is_try, self.is_try)
    }
}

impl ScalarUDFImpl for MakeTimestampNtz {
    fn name(&self) -> &str {
        "spark_make_timestamp_ntz"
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
        let field = self
            .delegate_for_arity(args.arg_fields.len())
            .return_field_from_args(args)?;
        Ok(Arc::new(Field::new(
            self.name(),
            field.data_type().clone(),
            field.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.delegate_for_arity(args.args.len())
            .invoke_with_args(args)
    }
}
