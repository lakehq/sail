// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{Array, Int32Array};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use super::srid::srid_of_field;

/// ST_SRID - the SRID of a geometry or geography.
///
/// The SRID is part of the type, so the result is the same for every non-NULL row.
/// A NULL input gives NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct StSrid {
    signature: Signature,
}

impl Default for StSrid {
    fn default() -> Self {
        Self::new()
    }
}

impl StSrid {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for StSrid {
    fn name(&self) -> &str {
        "st_srid"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        let Some(field) = args.arg_fields.first() else {
            return exec_err!("st_srid requires exactly 1 argument");
        };
        srid_of_field(self.name(), field)?;
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Int32,
            field.is_nullable(),
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [value] = args.args.as_slice() else {
            return exec_err!(
                "st_srid requires exactly 1 argument, got {}",
                args.args.len()
            );
        };
        let Some(field) = args.arg_fields.first() else {
            return exec_err!("st_srid requires the argument field");
        };
        let (_, srid) = srid_of_field(self.name(), field)?;
        match value {
            ColumnarValue::Scalar(scalar) => Ok(ColumnarValue::Scalar(ScalarValue::Int32(
                (!scalar.is_null()).then_some(srid),
            ))),
            ColumnarValue::Array(array) => {
                let result: Int32Array = (0..array.len())
                    .map(|i| array.is_valid(i).then_some(srid))
                    .collect();
                Ok(ColumnarValue::Array(Arc::new(result)))
            }
        }
    }
}
