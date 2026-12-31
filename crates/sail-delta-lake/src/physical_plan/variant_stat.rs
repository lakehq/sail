// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::cast::as_string_array;
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use crate::writer::stats::decode_variant_stats_bound;

/// Extracts a typed bound from a Z85-encoded Delta shredded Variant statistics column
/// during metadata-as-data replay pruning.
///
/// Signature: `delta_variant_stat_bound(z85_col: Utf8, normalized_path: Utf8, target_type: Utf8)`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct DeltaVariantStatBound {
    signature: Signature,
}

impl Default for DeltaVariantStatBound {
    fn default() -> Self {
        Self {
            signature: Signature::exact(
                vec![DataType::Utf8, DataType::Utf8, DataType::Utf8],
                Volatility::Immutable,
            ),
        }
    }
}

fn parse_target_type(scalar: &ScalarValue) -> Result<DataType> {
    let type_str = match scalar {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => s.as_str(),
        _ => {
            return exec_err!(
                "delta_variant_stat_bound target_type must be a non-null string literal"
            );
        }
    };
    type_str.parse::<DataType>().map_err(|e| {
        datafusion_common::DataFusionError::Execution(format!(
            "delta_variant_stat_bound invalid target_type '{type_str}': {e}"
        ))
    })
}

fn parse_path(scalar: &ScalarValue) -> Result<&str> {
    match scalar {
        ScalarValue::Utf8(Some(s))
        | ScalarValue::LargeUtf8(Some(s))
        | ScalarValue::Utf8View(Some(s)) => Ok(s.as_str()),
        _ => {
            exec_err!("delta_variant_stat_bound normalized_path must be a non-null string literal")
        }
    }
}

impl ScalarUDFImpl for DeltaVariantStatBound {
    fn name(&self) -> &str {
        "delta_variant_stat_bound"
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
        let Some(Some(target_type_scalar)) = args.scalar_arguments.get(2) else {
            return exec_err!(
                "delta_variant_stat_bound requires a constant target_type string as arg 2"
            );
        };
        let target_type = parse_target_type(target_type_scalar)?;
        Ok(Arc::new(Field::new(self.name(), target_type, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [encoded_arg, path_arg, type_arg] = args.args.as_slice() else {
            return exec_err!("delta_variant_stat_bound requires three arguments");
        };
        let ColumnarValue::Scalar(path_scalar) = path_arg else {
            return exec_err!("delta_variant_stat_bound path must be a scalar string");
        };
        let ColumnarValue::Scalar(type_scalar) = type_arg else {
            return exec_err!("delta_variant_stat_bound target_type must be a scalar string");
        };
        let normalized_path = parse_path(path_scalar)?;
        let target_type = parse_target_type(type_scalar)?;
        let null_scalar = ScalarValue::try_from(&target_type)?;

        match encoded_arg {
            ColumnarValue::Scalar(ScalarValue::Utf8(value))
            | ColumnarValue::Scalar(ScalarValue::LargeUtf8(value))
            | ColumnarValue::Scalar(ScalarValue::Utf8View(value)) => {
                let bound = value
                    .as_deref()
                    .and_then(|s| decode_variant_stats_bound(s, normalized_path, &target_type))
                    .unwrap_or(null_scalar);
                Ok(ColumnarValue::Scalar(bound))
            }
            ColumnarValue::Array(array) => {
                let encoded: &StringArray = as_string_array(array)?;
                if encoded.is_empty() {
                    return Ok(ColumnarValue::Array(
                        datafusion::arrow::array::new_empty_array(&target_type),
                    ));
                }
                let scalars = (0..encoded.len()).map(|row| {
                    if encoded.is_null(row) {
                        null_scalar.clone()
                    } else {
                        decode_variant_stats_bound(
                            encoded.value(row),
                            normalized_path,
                            &target_type,
                        )
                        .unwrap_or_else(|| null_scalar.clone())
                    }
                });
                let out: ArrayRef = ScalarValue::iter_to_array(scalars)?;
                Ok(ColumnarValue::Array(out))
            }
            _ => exec_err!("delta_variant_stat_bound requires a Utf8 first argument"),
        }
    }
}
