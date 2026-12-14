// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{ArrayRef, StructArray};
use arrow::datatypes::{DataType, Field, Fields};
use datafusion::error::Result;
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::scalar::ScalarValue;
use datafusion_common::{exec_err, internal_err};
use parquet_variant_compute::{VariantType, cast_to_variant};
use sail_common_datafusion::variant::{VARIANT_VALUE_FIELD_NAME, variant_metadata_field};

use super::parse_json::convert_variant_binaryview_to_binary;

/// Implements `CAST(expr AS VARIANT)` for Spark-compatible variant conversion.
///
/// Converts any supported Arrow type to a Variant using `parquet-variant-compute`.
/// Map and Struct types are rejected (matching Spark behavior).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct CastToVariant {
    signature: Signature,
}

impl CastToVariant {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }

    pub fn validate_input_type(input_type: &DataType) -> Result<()> {
        match input_type {
            DataType::Map(_, _) => exec_err!("cannot cast MAP to VARIANT"),
            DataType::Struct(_) => exec_err!("cannot cast STRUCT to VARIANT"),
            _ => Ok(()),
        }
    }
}

impl Default for CastToVariant {
    fn default() -> Self {
        Self::new()
    }
}

impl ScalarUDFImpl for CastToVariant {
    fn name(&self) -> &str {
        "spark_cast_to_variant"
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
        let [arg] = args.arg_fields else {
            return exec_err!(
                "{} requires 1 argument, got {}",
                self.name(),
                args.arg_fields.len()
            );
        };
        let data_type = DataType::Struct(Fields::from(vec![
            Field::new(VARIANT_VALUE_FIELD_NAME, DataType::Binary, false),
            variant_metadata_field(DataType::Binary, false),
        ]));
        let nullable = arg.is_nullable()
            || matches!(
                arg.data_type(),
                DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Utf8View
                    | DataType::Date32
                    | DataType::Date64
            );
        Ok(Arc::new(
            Field::new(self.name(), data_type, nullable).with_extension_type(VariantType),
        ))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let input_type = args
            .arg_fields
            .first()
            .map(|f| f.data_type().clone())
            .unwrap_or(DataType::Null);

        Self::validate_input_type(&input_type)?;

        let arg = &args.args[0];
        match arg {
            ColumnarValue::Scalar(scalar) => {
                if scalar.is_null() {
                    // SQL NULL → NULL Variant struct (must match promised return type)
                    let fields = Fields::from(vec![
                        Field::new(VARIANT_VALUE_FIELD_NAME, DataType::Binary, false),
                        variant_metadata_field(DataType::Binary, false),
                    ]);
                    let null_struct = StructArray::new_null(fields, 1);
                    return Ok(ColumnarValue::Scalar(ScalarValue::Struct(Arc::new(
                        null_struct,
                    ))));
                }
                let arr = scalar.to_array()?;
                let variant_array = cast_to_variant(&arr)?;
                let struct_array: StructArray = variant_array.into();
                let struct_array = convert_variant_binaryview_to_binary(struct_array)?;
                Ok(ColumnarValue::Scalar(ScalarValue::Struct(Arc::new(
                    struct_array,
                ))))
            }
            ColumnarValue::Array(arr) => {
                let variant_array = cast_to_variant(arr.as_ref())?;
                let struct_array: StructArray = variant_array.into();
                let struct_array = convert_variant_binaryview_to_binary(struct_array)?;
                Ok(ColumnarValue::Array(Arc::new(struct_array) as ArrayRef))
            }
        }
    }
}
