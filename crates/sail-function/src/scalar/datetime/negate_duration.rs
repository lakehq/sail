// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, ArrowPrimitiveType, AsArray, new_null_array};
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

fn negate_duration_array<T: ArrowPrimitiveType<Native = i64>>(
    array: &ArrayRef,
) -> Result<ArrayRef> {
    let prim = array.as_primitive_opt::<T>().ok_or_else(|| {
        exec_datafusion_err!(
            "expected Duration array for `negate_duration`, got {}",
            array.data_type()
        )
    })?;
    Ok(Arc::new(prim.try_unary::<_, T, _>(checked_neg_duration)?))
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
        match arg {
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
        let raw_dt = arg.data_type();
        let nullable = arg.is_nullable() || raw_dt.is_null();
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
        if raw_dt.is_null() {
            field = field.with_data_type(DataType::Duration(TimeUnit::Microsecond));
        }
        Ok(Arc::new(field))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [arg] = args.args.as_slice() else {
            return exec_err!(
                "`negate_duration` function requires 1 argument, got {}",
                args.args.len()
            );
        };
        match arg {
            ColumnarValue::Scalar(scalar) => {
                let negated = match scalar {
                    ScalarValue::DurationSecond(v) => {
                        ScalarValue::DurationSecond(v.map(checked_neg_duration).transpose()?)
                    }
                    ScalarValue::DurationMillisecond(v) => {
                        ScalarValue::DurationMillisecond(v.map(checked_neg_duration).transpose()?)
                    }
                    ScalarValue::DurationMicrosecond(v) => {
                        ScalarValue::DurationMicrosecond(v.map(checked_neg_duration).transpose()?)
                    }
                    ScalarValue::DurationNanosecond(v) => {
                        ScalarValue::DurationNanosecond(v.map(checked_neg_duration).transpose()?)
                    }
                    ScalarValue::Null => ScalarValue::DurationMicrosecond(None),
                    other => {
                        return exec_err!(
                            "Unsupported scalar {other:?} for function negate_duration"
                        );
                    }
                };
                Ok(ColumnarValue::Scalar(negated))
            }
            ColumnarValue::Array(array) => {
                if *array.data_type() == DataType::Null {
                    return Ok(ColumnarValue::Array(new_null_array(
                        &DataType::Duration(TimeUnit::Microsecond),
                        array.len(),
                    )));
                }
                if !matches!(array.data_type(), DataType::Duration(_)) {
                    return exec_err!(
                        "Unsupported data type {:?} for function negate_duration",
                        array.data_type()
                    );
                }
                if array.null_count() == array.len() {
                    return Ok(ColumnarValue::Array(Arc::clone(array)));
                }
                let result = match array.data_type() {
                    DataType::Duration(TimeUnit::Second) => {
                        negate_duration_array::<DurationSecondType>(array)?
                    }
                    DataType::Duration(TimeUnit::Millisecond) => {
                        negate_duration_array::<DurationMillisecondType>(array)?
                    }
                    DataType::Duration(TimeUnit::Microsecond) => {
                        negate_duration_array::<DurationMicrosecondType>(array)?
                    }
                    DataType::Duration(TimeUnit::Nanosecond) => {
                        negate_duration_array::<DurationNanosecondType>(array)?
                    }
                    other => {
                        return exec_err!(
                            "Unsupported data type {other:?} for function negate_duration"
                        );
                    }
                };
                Ok(ColumnarValue::Array(result))
            }
        }
    }
}
