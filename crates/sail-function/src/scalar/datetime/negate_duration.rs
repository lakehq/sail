// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::datatypes::{
    DataType, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType,
    DurationSecondType, FieldRef, TimeUnit,
};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::spec::SAIL_SPARK_INTERVAL_METADATA_KEY;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::metadata::{
    field_spark_interval_metadata_raw, field_with_type_metadata,
};

use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};

#[inline]
fn checked_neg_duration(value: i64) -> Result<i64> {
    value.checked_neg().ok_or_else(|| {
        exec_datafusion_err!(
            "[INTERVAL_ARITHMETIC_OVERFLOW] Arithmetic overflow in interval negation"
        )
    })
}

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
            signature: Signature::user_defined(Volatility::Immutable),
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

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [arg] = arg_types else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                arg_types.len(),
            ));
        };
        match unwrap_dictionary_and_ree(arg) {
            dt @ DataType::Duration(_) => Ok(vec![dt.clone()]),
            DataType::Null => Ok(vec![DataType::Duration(TimeUnit::Microsecond)]),
            other => Err(unsupported_data_type_exec_err(
                self.name(),
                "Duration",
                other,
            )),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [arg] = take_function_args(self.name(), args.arg_fields)?;
        let raw_dt = unwrap_dictionary_and_ree(arg.data_type());
        let nullable =
            arg.is_nullable() || unpacked_values_nullable(arg.data_type()) || raw_dt.is_null();
        let mut field = field_with_type_metadata(self.name(), arg.as_ref(), nullable);
        if !field
            .metadata()
            .contains_key(SAIL_SPARK_INTERVAL_METADATA_KEY)
            && let Some(meta) = field_spark_interval_metadata_raw(arg.as_ref())
        {
            field.metadata_mut().insert(
                SAIL_SPARK_INTERVAL_METADATA_KEY.to_string(),
                meta.to_string(),
            );
        }
        let target_dt = if raw_dt.is_null() {
            DataType::Duration(TimeUnit::Microsecond)
        } else {
            raw_dt.clone()
        };
        if field.data_type() != &target_dt {
            field = field.with_data_type(target_dt);
        }
        Ok(Arc::new(field))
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
                ScalarValue::DurationSecond((*val).map(checked_neg_duration).transpose()?),
            )),
            ColumnarValue::Scalar(ScalarValue::DurationMillisecond(val)) => {
                Ok(ColumnarValue::Scalar(ScalarValue::DurationMillisecond(
                    (*val).map(checked_neg_duration).transpose()?,
                )))
            }
            ColumnarValue::Scalar(ScalarValue::DurationMicrosecond(val)) => {
                Ok(ColumnarValue::Scalar(ScalarValue::DurationMicrosecond(
                    (*val).map(checked_neg_duration).transpose()?,
                )))
            }
            ColumnarValue::Scalar(ScalarValue::DurationNanosecond(val)) => {
                Ok(ColumnarValue::Scalar(ScalarValue::DurationNanosecond(
                    (*val).map(checked_neg_duration).transpose()?,
                )))
            }
            ColumnarValue::Scalar(ScalarValue::Null) => Ok(ColumnarValue::Scalar(
                ScalarValue::DurationMicrosecond(None),
            )),
            ColumnarValue::Array(array) => {
                if array.null_count() == array.len() {
                    return Ok(ColumnarValue::Array(Arc::clone(array)));
                }
                let result: ArrayRef = match array.data_type() {
                    DataType::Duration(TimeUnit::Second) => Arc::new(
                        array
                            .as_primitive::<DurationSecondType>()
                            .try_unary::<_, DurationSecondType, _>(checked_neg_duration)?,
                    ),
                    DataType::Duration(TimeUnit::Millisecond) => Arc::new(
                        array
                            .as_primitive::<DurationMillisecondType>()
                            .try_unary::<_, DurationMillisecondType, _>(checked_neg_duration)?,
                    ),
                    DataType::Duration(TimeUnit::Microsecond) => Arc::new(
                        array
                            .as_primitive::<DurationMicrosecondType>()
                            .try_unary::<_, DurationMicrosecondType, _>(checked_neg_duration)?,
                    ),
                    DataType::Duration(TimeUnit::Nanosecond) => Arc::new(
                        array
                            .as_primitive::<DurationNanosecondType>()
                            .try_unary::<_, DurationNanosecondType, _>(checked_neg_duration)?,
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
