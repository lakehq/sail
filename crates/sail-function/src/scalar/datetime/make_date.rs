// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common_datafusion::data_type::unpacked_values_nullable;

/// Spark-compatible `make_date(year, month, day)` (`tag 131`).
/// Full wide-calendar kernel populated in `M5` (`make_date.rs`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MakeDate {
    ansi_mode: bool,
    signature: Signature,
}

impl MakeDate {
    pub fn new(ansi_mode: bool) -> Self {
        Self {
            ansi_mode,
            signature: Signature::any(3, Volatility::Immutable),
        }
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }
}

impl ScalarUDFImpl for MakeDate {
    fn name(&self) -> &str {
        "make_date"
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
        let nullable = !self.ansi_mode
            || args
                .arg_fields
                .iter()
                .any(|f| f.is_nullable() || unpacked_values_nullable(f.data_type()));
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Date32,
            nullable,
        )))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("`make_date` kernel is wired in Milestone M5")
    }
}
