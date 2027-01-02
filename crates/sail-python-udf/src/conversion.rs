// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_pyarrow::{FromPyArrow, ToPyArrow};
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef, UnionFields};
use datafusion_common::arrow::array::ArrayData;
use pyo3::exceptions::PyRuntimeError;
use pyo3::{Bound, BoundObject, IntoPyObject, Py, PyAny, PyErr, PyResult, Python};
use sail_common_datafusion::metadata::{field_time_precision, field_with_time_precision};
use sail_common_datafusion::schema::{
    normalize_array, normalize_data_type, normalize_field_with_options, normalize_record_batch,
    normalize_schema, spark_arrow_array, spark_arrow_data_type, spark_arrow_field,
    spark_arrow_record_batch, spark_arrow_schema,
};

/// A trait that defines the custom behavior of converting Rust data to a Python object.
pub trait TryToPy<'py> {
    type Target;
    type Output: BoundObject<'py, Self::Target>;
    type Error: Into<PyErr>;

    fn try_to_py(
        &self,
        py: Python<'py>,
        large_var_types: bool,
    ) -> Result<Self::Output, Self::Error>;
}

impl<'py> TryToPy<'py> for &Field {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn try_to_py(
        &self,
        py: Python<'py>,
        large_var_types: bool,
    ) -> Result<Self::Output, Self::Error> {
        let field = Arc::new(hoist_encoded_time_metadata(self));
        spark_arrow_field(
            normalize_field_with_options(&field, large_var_types, !large_var_types).as_ref(),
        )
        .to_pyarrow(py)
        .map(|obj| obj.into_bound())
    }
}

fn hoist_encoded_time_metadata(field: &Field) -> Field {
    let field = match field_time_precision(field) {
        Some(precision) => field_with_time_precision(field.clone(), precision),
        None => field.clone(),
    };
    let dt = hoist_encoded_time_metadata_in_type(field.data_type());
    field.with_data_type(dt)
}

fn hoist_encoded_time_metadata_in_type(data_type: &DataType) -> DataType {
    let child = |field: &FieldRef| Arc::new(hoist_encoded_time_metadata(field));
    match data_type {
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(child).collect()),
        DataType::List(field) => DataType::List(child(field)),
        DataType::LargeList(field) => DataType::LargeList(child(field)),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(child(field), *size),
        DataType::ListView(field) => DataType::ListView(child(field)),
        DataType::LargeListView(field) => DataType::LargeListView(child(field)),
        DataType::Map(field, sorted) => DataType::Map(child(field), *sorted),
        DataType::Dictionary(key, value) => DataType::Dictionary(
            key.clone(),
            Box::new(hoist_encoded_time_metadata_in_type(value)),
        ),
        DataType::RunEndEncoded(run_ends, values) => {
            DataType::RunEndEncoded(Arc::clone(run_ends), child(values))
        }
        DataType::Union(fields, mode) => {
            let (ids, new_fields): (Vec<i8>, Vec<FieldRef>) =
                fields.iter().map(|(id, field)| (id, child(field))).unzip();
            UnionFields::try_new(ids, new_fields)
                .map(|uf| DataType::Union(uf, *mode))
                .unwrap_or_else(|_| data_type.clone())
        }
        _ => data_type.clone(),
    }
}

impl<'py> TryToPy<'py> for &DataType {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn try_to_py(
        &self,
        py: Python<'py>,
        large_var_types: bool,
    ) -> Result<Self::Output, Self::Error> {
        spark_arrow_data_type(&normalize_data_type(
            self,
            large_var_types,
            !large_var_types,
        ))
        .to_pyarrow(py)
        .map(|obj| obj.into_bound())
    }
}

impl<'py> TryToPy<'py> for &[DataType] {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn try_to_py(
        &self,
        py: Python<'py>,
        large_var_types: bool,
    ) -> Result<Self::Output, Self::Error> {
        self.iter()
            .map(|x| x.try_to_py(py, large_var_types))
            .collect::<PyResult<Vec<_>>>()
            .map(|x| x.into_pyobject(py))?
    }
}

impl<'py> TryToPy<'py> for ArrayRef {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn try_to_py(
        &self,
        py: Python<'py>,
        large_var_types: bool,
    ) -> Result<Self::Output, Self::Error> {
        normalize_array(self, large_var_types, !large_var_types)
            .and_then(|array| spark_arrow_array(&array))
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?
            .into_data()
            .to_pyarrow(py)
            .map(|obj| obj.into_bound())
    }
}

impl<'py> TryToPy<'py> for &[ArrayRef] {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn try_to_py(
        &self,
        py: Python<'py>,
        large_var_types: bool,
    ) -> Result<Self::Output, Self::Error> {
        self.iter()
            .map(|x| x.try_to_py(py, large_var_types))
            .collect::<PyResult<Vec<_>>>()
            .map(|x| x.into_pyobject(py))?
    }
}

impl<'py> TryToPy<'py> for Vec<ArrayRef> {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn try_to_py(
        &self,
        py: Python<'py>,
        large_var_types: bool,
    ) -> Result<Self::Output, Self::Error> {
        self.as_slice().try_to_py(py, large_var_types)
    }
}

impl<'py> TryToPy<'py> for &Schema {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn try_to_py(
        &self,
        py: Python<'py>,
        large_var_types: bool,
    ) -> Result<Self::Output, Self::Error> {
        spark_arrow_schema(&normalize_schema(self, large_var_types, !large_var_types))
            .to_pyarrow(py)
            .map(|obj| obj.into_bound())
    }
}

impl<'py> TryToPy<'py> for SchemaRef {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn try_to_py(
        &self,
        py: Python<'py>,
        large_var_types: bool,
    ) -> Result<Self::Output, Self::Error> {
        self.as_ref().try_to_py(py, large_var_types)
    }
}

impl<'py> TryToPy<'py> for RecordBatch {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn try_to_py(
        &self,
        py: Python<'py>,
        large_var_types: bool,
    ) -> Result<Self::Output, Self::Error> {
        normalize_record_batch(self, large_var_types, !large_var_types)
            .and_then(|batch| spark_arrow_record_batch(&batch))
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?
            .to_pyarrow(py)
            .map(|obj| obj.into_bound())
    }
}

/// A trait that defines the custom behavior of converting a Python object to Rust data.
pub trait TryFromPy: Sized {
    fn try_from_py(py: Python, obj: &Py<PyAny>) -> PyResult<Self>;
}

impl TryFromPy for ArrayData {
    fn try_from_py(py: Python, obj: &Py<PyAny>) -> PyResult<Self> {
        Self::from_pyarrow_bound(obj.bind(py))
    }
}

impl TryFromPy for RecordBatch {
    fn try_from_py(py: Python, obj: &Py<PyAny>) -> PyResult<Self> {
        Self::from_pyarrow_bound(obj.bind(py))
    }
}
