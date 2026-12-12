// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray, Float64Array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct Sqrt {
    signature: Signature,
}

impl Default for Sqrt {
    fn default() -> Self {
        Self::new()
    }
}

impl Sqrt {
    pub fn new() -> Self {
        Self {
            signature: Signature::uniform(1, vec![DataType::Float64], Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for Sqrt {
    fn name(&self) -> &str {
        "spark_sqrt"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Float64, true)))
    }

    fn is_strict(&self) -> bool {
        true
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [arg] = args.args.as_slice() else {
            return exec_err!("sqrt expects exactly one argument");
        };
        match arg {
            ColumnarValue::Scalar(ScalarValue::Float64(value)) => Ok(ColumnarValue::Scalar(
                ScalarValue::Float64(value.map(f64::sqrt)),
            )),
            ColumnarValue::Array(array) if array.data_type() == &DataType::Float64 => {
                let values: Float64Array = array.as_primitive::<Float64Type>().unary(f64::sqrt);
                Ok(ColumnarValue::Array(Arc::new(values) as ArrayRef))
            }
            other => exec_err!(
                "sqrt expects a double argument, got {:?}",
                other.data_type()
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use datafusion_common::config::ConfigOptions;

    use super::*;

    #[test]
    fn negative_input_returns_nan() -> Result<()> {
        let result = Sqrt::new().invoke_with_args(ScalarFunctionArgs {
            args: vec![ColumnarValue::Scalar(ScalarValue::Float64(Some(-1.0)))],
            arg_fields: vec![Arc::new(Field::new("v", DataType::Float64, false))],
            number_rows: 1,
            return_field: Arc::new(Field::new("sqrt", DataType::Float64, false)),
            config_options: Arc::new(ConfigOptions::default()),
        })?;

        let ColumnarValue::Scalar(ScalarValue::Float64(Some(value))) = result else {
            return exec_err!("sqrt should return a Float64 scalar");
        };
        assert!(value.is_nan());
        Ok(())
    }
}
