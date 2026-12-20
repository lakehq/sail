// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_pyarrow::{FromPyArrow, ToPyArrow};
use datafusion::arrow::array::{Array, ArrayRef, RecordBatch, make_array};
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion_common::arrow::array::ArrayData;
use pyo3::exceptions::PyRuntimeError;
use pyo3::{Bound, BoundObject, IntoPyObject, Py, PyAny, PyErr, PyResult, Python};
use sail_common_datafusion::array::record_batch::cast_array_positionally_recursively;
use sail_common_datafusion::schema::{
    PySparkWireOptions, pyspark_wire_array, pyspark_wire_data_type, pyspark_wire_record_batch,
    pyspark_wire_schema,
};

/// A trait that defines the custom behavior of converting Rust data to a Python object.
///
/// `TIMESTAMP_LTZ` values retain their canonical unshifted UTC epoch `i64` buffer and are
/// zero-copy re-labelled to `options.tz`, while non-PySpark physical Arrow types are normalized
/// recursively via `sail_common_datafusion::schema::pyspark_wire_*`.
pub trait TryToPy<'py> {
    type Target;
    type Output: BoundObject<'py, Self::Target>;
    type Error: Into<PyErr>;

    fn try_to_py_with_options(
        &self,
        py: Python<'py>,
        options: &PySparkWireOptions,
    ) -> Result<Self::Output, Self::Error>;

    fn try_to_py(
        &self,
        py: Python<'py>,
        large_var_types: bool,
    ) -> Result<Self::Output, Self::Error> {
        let options = PySparkWireOptions::python_udf(Arc::from("UTC"), large_var_types);
        self.try_to_py_with_options(py, &options)
    }
}

impl<'py> TryToPy<'py> for &DataType {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn try_to_py_with_options(
        &self,
        py: Python<'py>,
        options: &PySparkWireOptions,
    ) -> Result<Self::Output, Self::Error> {
        pyspark_wire_data_type(self, options)
            .to_pyarrow(py)
            .map(|obj| obj.into_bound())
    }
}

impl<'py> TryToPy<'py> for &[DataType] {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn try_to_py_with_options(
        &self,
        py: Python<'py>,
        options: &PySparkWireOptions,
    ) -> Result<Self::Output, Self::Error> {
        self.iter()
            .map(|x| x.try_to_py_with_options(py, options))
            .collect::<PyResult<Vec<_>>>()
            .map(|x| x.into_pyobject(py))?
    }
}

impl<'py> TryToPy<'py> for ArrayRef {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn try_to_py_with_options(
        &self,
        py: Python<'py>,
        options: &PySparkWireOptions,
    ) -> Result<Self::Output, Self::Error> {
        pyspark_wire_array(self, options)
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

    fn try_to_py_with_options(
        &self,
        py: Python<'py>,
        options: &PySparkWireOptions,
    ) -> Result<Self::Output, Self::Error> {
        self.iter()
            .map(|x| x.try_to_py_with_options(py, options))
            .collect::<PyResult<Vec<_>>>()
            .map(|x| x.into_pyobject(py))?
    }
}

impl<'py> TryToPy<'py> for Vec<ArrayRef> {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn try_to_py_with_options(
        &self,
        py: Python<'py>,
        options: &PySparkWireOptions,
    ) -> Result<Self::Output, Self::Error> {
        self.as_slice().try_to_py_with_options(py, options)
    }
}

impl<'py> TryToPy<'py> for &Schema {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn try_to_py_with_options(
        &self,
        py: Python<'py>,
        options: &PySparkWireOptions,
    ) -> Result<Self::Output, Self::Error> {
        pyspark_wire_schema(self, options)
            .to_pyarrow(py)
            .map(|obj| obj.into_bound())
    }
}

impl<'py> TryToPy<'py> for SchemaRef {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn try_to_py_with_options(
        &self,
        py: Python<'py>,
        options: &PySparkWireOptions,
    ) -> Result<Self::Output, Self::Error> {
        self.as_ref().try_to_py_with_options(py, options)
    }
}

impl<'py> TryToPy<'py> for RecordBatch {
    type Target = PyAny;
    type Output = Bound<'py, Self::Target>;
    type Error = PyErr;

    fn try_to_py_with_options(
        &self,
        py: Python<'py>,
        options: &PySparkWireOptions,
    ) -> Result<Self::Output, Self::Error> {
        pyspark_wire_record_batch(self, options)
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?
            .as_ref()
            .to_pyarrow(py)
            .map(|obj| obj.into_bound())
    }
}

pub fn cast_py_output_array(
    data: ArrayData,
    target_type: &DataType,
) -> datafusion_common::Result<ArrayRef> {
    cast_array_positionally_recursively(&make_array(data), target_type)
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
