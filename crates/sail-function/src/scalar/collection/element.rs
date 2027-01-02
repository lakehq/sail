// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion_functions_nested::extract::ArrayElement;
use datafusion_functions_nested::map_extract::MapExtract;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_datafusion::metadata::field_with_type_metadata;
use sail_common_datafusion::udf::relabel_columnar_to_type;
use sail_common_datafusion::utils::scalar::scalar_from_array;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct CollectionElement {
    map: bool,
    signature: Signature,
}

impl CollectionElement {
    pub fn array() -> Self {
        Self {
            map: false,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    pub fn is_map(&self) -> bool {
        self.map
    }

    pub fn map() -> Self {
        Self {
            map: true,
            signature: MapExtract::new().signature().clone(),
        }
    }
}

pub fn array_element(array: Expr, index: Expr) -> Expr {
    ScalarUDF::from(CollectionElement::array()).call(vec![array, index])
}

pub fn map_element(map: Expr, key: Expr) -> Expr {
    ScalarUDF::from(CollectionElement::map()).call(vec![map, key])
}

impl ScalarUDFImpl for CollectionElement {
    fn name(&self) -> &str {
        if self.map {
            "spark_map_element"
        } else {
            "spark_array_element"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if self.map {
            MapExtract::new().coerce_types(arg_types)
        } else {
            let [array_type, index_type] = arg_types else {
                return exec_err!("{} expects two arguments", self.name());
            };
            if !matches!(
                unwrap_dictionary_and_ree(index_type),
                DataType::Null
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
            ) {
                return plan_err!("{} does not support index type {index_type}", self.name());
            }
            let coerced_array = match unwrap_dictionary_and_ree(array_type) {
                DataType::Null => DataType::Null,
                DataType::List(f) | DataType::FixedSizeList(f, _) | DataType::ListView(f) => {
                    DataType::List(Arc::clone(f))
                }
                DataType::LargeList(f) | DataType::LargeListView(f) => {
                    DataType::LargeList(Arc::clone(f))
                }
                other => return plan_err!("{} does not support type {other}", self.name()),
            };
            Ok(vec![coerced_array, DataType::Int64])
        }
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [collection, _] = args.arg_fields else {
            return exec_err!("{} expects two arguments", self.name());
        };
        let field = match unwrap_dictionary_and_ree(collection.data_type()) {
            DataType::List(field)
            | DataType::LargeList(field)
            | DataType::FixedSizeList(field, _)
            | DataType::ListView(field)
            | DataType::LargeListView(field)
                if !self.map =>
            {
                field
            }
            DataType::Map(entries, _) if self.map => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return exec_err!("expected map entries struct");
                };
                let [_, value] = fields.as_ref() else {
                    return exec_err!("expected map entries struct with key and value fields");
                };
                value
            }
            DataType::Null => return Ok(Arc::new(Field::new(self.name(), DataType::Null, true))),
            other => return exec_err!("{} does not support {other}", self.name()),
        };
        Ok(Arc::new(field_with_type_metadata(self.name(), field, true)))
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let scalar = args
            .args
            .iter()
            .all(|arg| matches!(arg, ColumnarValue::Scalar(_)));
        // Invoke the existing kernels with arrays: their scalar adapters rebuild list fields.
        args.args = ColumnarValue::values_to_arrays(&args.args)?
            .into_iter()
            .map(ColumnarValue::Array)
            .collect();
        if self.map {
            let mut extract_args = args.clone();
            let scalar_arguments = vec![None; extract_args.arg_fields.len()];
            let extract_field = MapExtract::new().return_field_from_args(ReturnFieldArgs {
                arg_fields: &extract_args.arg_fields,
                scalar_arguments: &scalar_arguments,
            })?;
            extract_args.return_field = Arc::clone(&extract_field);
            let extracted = MapExtract::new().invoke_with_args(extract_args)?;
            let rows = match &extracted {
                ColumnarValue::Array(array) => array.len(),
                ColumnarValue::Scalar(_) => 1,
            };
            args.args = vec![
                extracted,
                ColumnarValue::Array(ScalarValue::Int64(Some(1)).to_array_of_size(rows)?),
            ];
            args.arg_fields = vec![
                extract_field,
                Arc::new(Field::new("index", DataType::Int64, false)),
            ];
        }
        let desired_return_type = args.return_field.data_type().clone();
        let result = ArrayElement::new().invoke_with_args(args)?;
        let result = relabel_columnar_to_type(result, &desired_return_type)?;
        match result {
            ColumnarValue::Array(array) if scalar => {
                Ok(ColumnarValue::Scalar(scalar_from_array(&array, 0)?))
            }
            other => Ok(other),
        }
    }
}
