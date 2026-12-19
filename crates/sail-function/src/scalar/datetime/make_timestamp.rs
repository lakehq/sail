// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use datafusion_common::{Result, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common_datafusion::data_type::unpacked_values_nullable;

/// Spark-compatible `make_timestamp*` / `try_make_timestamp*` (`tag 132`, 1/2/3/6/7-arg).
/// Full wide-calendar kernel populated in `M5` (`make_timestamp.rs`).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MakeTimestamp {
    timezone: Option<Arc<str>>,
    is_ltz: bool,
    ansi_mode: bool,
    is_try: bool,
    signature: Signature,
}

impl MakeTimestamp {
    pub fn new(timezone: Option<Arc<str>>, is_ltz: bool, ansi_mode: bool, is_try: bool) -> Self {
        Self {
            timezone,
            is_ltz,
            ansi_mode,
            is_try,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }

    pub fn timezone_arc(&self) -> Option<&Arc<str>> {
        self.timezone.as_ref()
    }

    pub fn is_ltz(&self) -> bool {
        self.is_ltz
    }

    pub fn ansi_mode(&self) -> bool {
        self.ansi_mode
    }

    pub fn is_try(&self) -> bool {
        self.is_try
    }
}

impl ScalarUDFImpl for MakeTimestamp {
    fn name(&self) -> &str {
        match (self.is_ltz, self.is_try) {
            (true, false) => "make_timestamp_ltz",
            (true, true) => "try_make_timestamp_ltz",
            (false, false) => "make_timestamp_ntz",
            (false, true) => "try_make_timestamp_ntz",
        }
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
        let any_nullable = args
            .arg_fields
            .iter()
            .any(|f| f.is_nullable() || unpacked_values_nullable(f.data_type()));
        let nullable = match args.arg_fields.len() {
            2 if !self.is_ltz => true,
            1..=3 => any_nullable,
            _ => {
                if self.ansi_mode && !self.is_try {
                    any_nullable
                } else {
                    true
                }
            }
        };
        let dt = DataType::Timestamp(TimeUnit::Microsecond, self.is_ltz.then(|| Arc::from("UTC")));
        Ok(Arc::new(Field::new(self.name(), dt, nullable)))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("`make_timestamp` kernel is wired in Milestone M5")
    }
}
