// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::cast::as_binary_array;
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::geoarrow::extension::GeoArrowWkbType;

use super::wkb_reader::validate_geography;

/// ST_GeoGFromWKB - Convert WKB to Geography(4326)
///
/// Input: Binary containing WKB
/// Output: Binary with type Geography(4326)
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct StGeogFromWKB {
    signature: Signature,
}

impl Default for StGeogFromWKB {
    fn default() -> Self {
        Self::new()
    }
}

impl StGeogFromWKB {
    pub fn new() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Binary], Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for StGeogFromWKB {
    fn name(&self) -> &str {
        "st_geogfromwkb"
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
        let mut metadata = HashMap::new();
        metadata.insert(
            arrow_schema::extension::EXTENSION_TYPE_NAME_KEY.to_string(),
            GeoArrowWkbType::NAME.to_string(),
        );
        metadata.insert(
            arrow_schema::extension::EXTENSION_TYPE_METADATA_KEY.to_string(),
            r#"{"crs":"OGC:CRS84","edges":"spherical"}"#.to_string(),
        );
        let nullable = args.arg_fields.iter().any(|f| f.is_nullable());
        Ok(Arc::new(
            Field::new(self.name(), DataType::Binary, nullable).with_metadata(metadata),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let args = args.args;

        if args.len() != 1 {
            return exec_err!(
                "st_geogfromwkb requires exactly 1 argument, got {}",
                args.len()
            );
        }

        match &args[0] {
            ColumnarValue::Scalar(ScalarValue::Binary(Some(b))) => {
                if let Err(e) = validate_geography(b) {
                    return exec_err!("Invalid WKB: {}", e);
                }
                Ok(ColumnarValue::Scalar(ScalarValue::Binary(Some(b.to_vec()))))
            }
            ColumnarValue::Scalar(ScalarValue::Binary(None)) => {
                Ok(ColumnarValue::Scalar(ScalarValue::Binary(None)))
            }
            ColumnarValue::Array(array) => {
                let binary_array = as_binary_array(array)?;
                for (i, opt) in binary_array.iter().enumerate() {
                    if let Some(b) = opt
                        && let Err(e) = validate_geography(b)
                    {
                        return exec_err!("Invalid WKB at index {}: {}", i, e);
                    }
                }
                Ok(ColumnarValue::Array(array.clone()))
            }
            other => exec_err!("Unsupported argument type for st_geogfromwkb: {:?}", other),
        }
    }
}
