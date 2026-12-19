// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef};
use datafusion_common::{Result, exec_err, internal_err};
use datafusion_expr::interval_arithmetic::Interval;
use datafusion_expr::sort_properties::{ExprProperties, SortProperties};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

/// View-pinned identity marker attached to `ORDER BY` expressions of temporal `RANGE` window
/// frames with finite offset bounds, triggering [`SparkTimestampRangeWindowExec`] in physical
/// optimization without attaching non-`"UTC"` timezone labels to `DataType::Timestamp`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TimestampRangeOrder {
    signature: Signature,
    timezone: Option<Arc<str>>,
}

impl TimestampRangeOrder {
    pub fn new(timezone: Option<Arc<str>>) -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
            timezone,
        }
    }

    pub fn timezone(&self) -> Option<&str> {
        self.timezone.as_deref()
    }

    pub fn timezone_arc(&self) -> Option<&Arc<str>> {
        self.timezone.as_ref()
    }
}

impl ScalarUDFImpl for TimestampRangeOrder {
    fn name(&self) -> &str {
        "spark_timestamp_range_order"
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
        let Some(first) = args.arg_fields.first() else {
            return exec_err!("spark_timestamp_range_order expects 1 argument");
        };
        Ok(Arc::clone(first))
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        args.args
            .into_iter()
            .next()
            .ok_or_else(|| datafusion_common::exec_datafusion_err!("expected 1 argument"))
    }

    fn evaluate_bounds(&self, input: &[&Interval]) -> Result<Interval> {
        let Some(first) = input.first() else {
            return internal_err!("spark_timestamp_range_order expects 1 interval input");
        };
        Ok((*first).clone())
    }

    fn output_ordering(&self, inputs: &[ExprProperties]) -> Result<SortProperties> {
        Ok(inputs
            .first()
            .map(|p| p.sort_properties)
            .unwrap_or(SortProperties::Unordered))
    }

    fn preserves_lex_ordering(&self, _inputs: &[ExprProperties]) -> Result<bool> {
        Ok(true)
    }

    fn strictly_order_preserving(&self, _inputs: &[ExprProperties]) -> Result<bool> {
        Ok(true)
    }
}
