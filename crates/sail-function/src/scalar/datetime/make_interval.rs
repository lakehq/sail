// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion_common::{Result, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_spark::function::datetime::make_interval::SparkMakeInterval as DfSparkMakeInterval;

/// Sail-owned `make_interval` / `try_make_interval` (`tag 133`), delegating to DataFusion Spark
/// in `M2`–`M4` and upgraded in place with checked `i128` nanosecond scaling in `M5`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkMakeInterval {
    ansi_mode: bool,
    is_try: bool,
    inner: DfSparkMakeInterval,
}

impl Default for SparkMakeInterval {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkMakeInterval {
    pub fn new() -> Self {
        Self::from_parts(true, false)
    }

    pub fn from_parts(ansi_mode: bool, is_try: bool) -> Self {
        Self {
            ansi_mode,
            is_try,
            inner: DfSparkMakeInterval::new(),
        }
    }

    pub fn with_ansi_mode(mut self, ansi_mode: bool) -> Self {
        self.ansi_mode = ansi_mode;
        self
    }

    pub fn with_is_try(mut self, is_try: bool) -> Self {
        self.is_try = is_try;
        self
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }
}

impl ScalarUDFImpl for SparkMakeInterval {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        self.inner.return_field_from_args(args)
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.inner.invoke_with_args(args)
    }
}
