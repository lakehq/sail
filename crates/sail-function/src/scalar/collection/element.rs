// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, Fields};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, Expr, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
};
use datafusion_functions_nested::extract::ArrayElement;
use datafusion_functions_nested::map_extract::MapExtract;
use sail_common_datafusion::metadata::{
    field_time_precision, field_with_time_precision, field_with_type_metadata,
};
use sail_common_datafusion::type_coercion::binary_type_coercion::time_coercion;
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
            signature: ArrayElement::new().signature().clone(),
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
            if let [DataType::Map(entries, sorted), key_dt] = arg_types
                && let DataType::Struct(fields) = entries.data_type()
                && let (Some(key_field), Some(value_field)) = (fields.first(), fields.get(1))
                && let Some(common_time) = time_coercion(key_field.data_type(), key_dt)
            {
                let src_p = field_time_precision(key_field.as_ref());
                let mut new_key = key_field
                    .as_ref()
                    .clone()
                    .with_data_type(common_time.clone());
                if let Some(p) = src_p {
                    new_key = field_with_time_precision(new_key, p);
                }
                let new_entries =
                    Arc::new(entries.as_ref().clone().with_data_type(DataType::Struct(
                        Fields::from(vec![Arc::new(new_key), Arc::clone(value_field)]),
                    )));
                return Ok(vec![DataType::Map(new_entries, *sorted), common_time]);
            }
            MapExtract::new().coerce_types(arg_types)
        } else {
            ArrayElement::new().coerce_types(arg_types)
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
        let field = match collection.data_type() {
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
