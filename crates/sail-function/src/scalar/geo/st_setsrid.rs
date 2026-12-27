// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::new_null_array;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use super::srid::{arc, constant_srid, field_with_srid, srid_of_field, validate_srid};

/// ST_SetSRID - the same geometry or geography with a different SRID.
///
/// The bytes are unchanged; only the type changes. The SRID must be a constant that the type
/// supports (geometry: 0, 3857, 4326; geography: 4326). A NULL SRID gives NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct StSetSrid {
    signature: Signature,
}

impl Default for StSetSrid {
    fn default() -> Self {
        Self::new()
    }
}

impl StSetSrid {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }

    /// The result field, or `None` when the SRID argument is NULL.
    fn result_field(&self, args: &ReturnFieldArgs) -> Result<(Arc<Field>, bool)> {
        let [geo, _] = args.arg_fields else {
            return exec_err!("st_setsrid requires exactly 2 arguments");
        };
        let (kind, _) = srid_of_field(self.name(), geo)?;
        let srid = constant_srid(self.name(), args.scalar_arguments.get(1).copied().flatten())?;
        match srid {
            Some(srid) => {
                let srid = validate_srid(kind, srid)?;
                let field = field_with_srid(self.name(), kind, srid, geo.is_nullable())?;
                Ok((arc(field), false))
            }
            // The type of the result is the type of the input; every value is NULL.
            None => {
                let field = geo
                    .as_ref()
                    .clone()
                    .with_name(self.name())
                    .with_nullable(true);
                Ok((arc(field), true))
            }
        }
    }
}

impl ScalarUDFImpl for StSetSrid {
    fn name(&self) -> &str {
        "st_setsrid"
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
        Ok(self.result_field(&args)?.0)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [geo, srid] = args.args.as_slice() else {
            return exec_err!(
                "st_setsrid requires exactly 2 arguments, got {}",
                args.args.len()
            );
        };
        let srid_is_null = match srid {
            ColumnarValue::Scalar(value) => value.is_null(),
            ColumnarValue::Array(_) => {
                return exec_err!("st_setsrid requires the SRID argument to be a constant");
            }
        };
        if srid_is_null {
            return Ok(match geo {
                ColumnarValue::Scalar(_) => ColumnarValue::Scalar(ScalarValue::Binary(None)),
                ColumnarValue::Array(array) => {
                    ColumnarValue::Array(new_null_array(&DataType::Binary, array.len()))
                }
            });
        }
        // The SRID was validated when the result field was built. The values are unchanged.
        Ok(geo.clone())
    }
}
