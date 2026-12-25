// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray};
use datafusion::arrow::datatypes::{
    DataType, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType,
    DurationSecondType, FieldRef, TimeUnit,
};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common_datafusion::metadata::field_with_type_metadata;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct NegateDuration {
    signature: Signature,
}

impl Default for NegateDuration {
    fn default() -> Self {
        Self::new()
    }
}

impl NegateDuration {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for NegateDuration {
    fn name(&self) -> &str {
        "negate_duration"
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
        let ScalarFunctionArgs { args, .. } = args;
        let [arg] = args.as_slice() else {
            return exec_err!(
                "`negate_duration` function requires 1 argument, got {}",
                args.len()
            );
        };
        match arg {
            ColumnarValue::Scalar(ScalarValue::DurationSecond(val)) => Ok(ColumnarValue::Scalar(
                ScalarValue::DurationSecond(val.map(|x| -x)),
            )),
            ColumnarValue::Scalar(ScalarValue::DurationMillisecond(val)) => Ok(
                ColumnarValue::Scalar(ScalarValue::DurationMillisecond(val.map(|x| -x))),
            ),
            ColumnarValue::Scalar(ScalarValue::DurationMicrosecond(val)) => Ok(
                ColumnarValue::Scalar(ScalarValue::DurationMicrosecond(val.map(|x| -x))),
            ),
            ColumnarValue::Scalar(ScalarValue::DurationNanosecond(val)) => Ok(
                ColumnarValue::Scalar(ScalarValue::DurationNanosecond(val.map(|x| -x))),
            ),
            ColumnarValue::Array(array) => {
                let result: ArrayRef = match array.data_type() {
                    DataType::Duration(TimeUnit::Second) => Arc::new(
                        array
                            .as_primitive::<DurationSecondType>()
                            .unary::<_, DurationSecondType>(|x| -x),
                    ),
                    DataType::Duration(TimeUnit::Millisecond) => Arc::new(
                        array
                            .as_primitive::<DurationMillisecondType>()
                            .unary::<_, DurationMillisecondType>(|x| -x),
                    ),
                    DataType::Duration(TimeUnit::Microsecond) => Arc::new(
                        array
                            .as_primitive::<DurationMicrosecondType>()
                            .unary::<_, DurationMicrosecondType>(|x| -x),
                    ),
                    DataType::Duration(TimeUnit::Nanosecond) => Arc::new(
                        array
                            .as_primitive::<DurationNanosecondType>()
                            .unary::<_, DurationNanosecondType>(|x| -x),
                    ),
                    other => {
                        return exec_err!(
                            "Unsupported data type {other:?} for function negate_duration"
                        );
                    }
                };
                Ok(ColumnarValue::Array(result))
            }
            other => exec_err!("Unsupported arg {other:?} for function negate_duration"),
        }
    }
}
