// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, ListArray, new_null_array};
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::cast::as_map_array;
use datafusion_common::{Result, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common_datafusion::array::encoding::unpack_encoded_array;
use sail_common_datafusion::data_type::{unpacked_values_nullable, unwrap_dictionary_and_ree};
use sail_common_datafusion::metadata::field_with_type_metadata;
use sail_common_datafusion::utils::scalar::scalar_from_array;

/// Spark-compatible `map_keys(map)` that extracts map keys zero-copy while preserving
/// logical-type metadata (such as `SPARK::time::precision`) on the returned list's element field.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct MapKeys {
    signature: Signature,
}

impl Default for MapKeys {
    fn default() -> Self {
        Self::new()
    }
}

impl MapKeys {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for MapKeys {
    fn name(&self) -> &str {
        "spark_map_keys"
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
        let [map_field] = args.arg_fields else {
            return exec_err!("spark_map_keys expects one argument");
        };
        let map_dt = unwrap_dictionary_and_ree(map_field.data_type());
        if map_dt.is_null() {
            return Ok(Arc::new(Field::new(self.name(), DataType::Null, true)));
        }
        let DataType::Map(entries_field, _) = map_dt else {
            return plan_err!(
                "spark_map_keys expected a map argument, got {}",
                map_field.data_type()
            );
        };
        let DataType::Struct(fields) = entries_field.data_type() else {
            return plan_err!(
                "spark_map_keys expected map entries struct, got {}",
                entries_field.data_type()
            );
        };
        let [key, _] = fields.as_ref() else {
            return plan_err!("spark_map_keys expected key and value fields");
        };
        // Keep internal list element nullability true to match Arrow/DataFusion list conventions
        // while preserving logical-type metadata (e.g. TIME(p) precision) on the key field.
        let item_field = Arc::new(field_with_type_metadata(
            Field::LIST_FIELD_DEFAULT_NAME,
            key,
            true,
        ));
        let nullable = map_field.is_nullable() || unpacked_values_nullable(map_field.data_type());
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::List(item_field),
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [map_arg] = args.args.as_slice() else {
            return exec_err!("spark_map_keys expects one argument");
        };
        let scalar = matches!(map_arg, ColumnarValue::Scalar(_));
        let array = map_arg.to_array(if scalar { 1 } else { args.number_rows })?;
        let unpacked = unpack_encoded_array(&array)?;
        let output: ArrayRef = if unpacked.data_type().is_null() {
            new_null_array(args.return_field.data_type(), unpacked.len())
        } else {
            let map_array = as_map_array(&unpacked)?;
            let DataType::List(item_field) = args.return_field.data_type() else {
                return internal_err!(
                    "spark_map_keys expected List return field, got {}",
                    args.return_field.data_type()
                );
            };
            Arc::new(ListArray::try_new(
                Arc::clone(item_field),
                map_array.offsets().clone(),
                Arc::clone(map_array.keys()),
                map_array.nulls().cloned(),
            )?)
        };
        if scalar {
            Ok(ColumnarValue::Scalar(scalar_from_array(&output, 0)?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}
