// SPDX-License-Identifier: Apache-2.0

use std::fmt::Debug;
use std::sync::Arc;

use datafusion::arrow::array::ArrayRef;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use pyo3::{Py, PyAny, Python};

use crate::cereal::pyspark_udf::PySparkUdfPayload;
use crate::config::PySparkUdfConfig;
use crate::conversion::{TryToPy, call_py_array_udf};
use crate::error::PyUdfError;
use crate::lazy::LazyPyObject;
use crate::python::spark::PySpark;
use crate::python::with_blocking_python;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PySparkUdfKind {
    Batch,
    ArrowBatch,
    ScalarPandas,
    // Extracted into partition stream execution during analysis.
    ScalarPandasIter,
    // Spark 4.0 Arrow-native scalar UDF types
    ScalarArrow,
    ScalarArrowIter,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PySparkUDF {
    signature: Signature,
    kind: PySparkUdfKind,
    name: String,
    payload: Vec<u8>,
    deterministic: bool,
    input_types: Vec<DataType>,
    output_type: DataType,
    config: Arc<PySparkUdfConfig>,
    udf: LazyPyObject,
}

impl PySparkUDF {
    pub fn new(
        kind: PySparkUdfKind,
        name: String,
        payload: Vec<u8>,
        deterministic: bool,
        input_types: Vec<DataType>,
        output_type: DataType,
        config: Arc<PySparkUdfConfig>,
    ) -> Self {
        Self {
            signature: Signature::exact(
                input_types.clone(),
                match deterministic {
                    true => Volatility::Immutable,
                    false => Volatility::Volatile,
                },
            ),
            kind,
            name,
            payload,
            deterministic,
            input_types,
            output_type,
            config,
            udf: LazyPyObject::new(),
        }
    }

    /// Returns the same UDF, whose calls are equal to the calls of all other equal shared UDFs.
    /// It is only used to compare plans, so that calls are never merged into one evaluation.
    pub fn to_shared(&self) -> Self {
        Self {
            udf: LazyPyObject::shared(),
            ..self.clone()
        }
    }

    pub fn kind(&self) -> PySparkUdfKind {
        self.kind
    }

    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    pub fn deterministic(&self) -> bool {
        self.deterministic
    }

    pub fn input_types(&self) -> &[DataType] {
        &self.input_types
    }

    pub fn output_type(&self) -> &DataType {
        &self.output_type
    }

    pub fn config(&self) -> &Arc<PySparkUdfConfig> {
        &self.config
    }

    fn udf(&self, py: Python) -> Result<Py<PyAny>> {
        let udf = self.udf.get_or_try_init(py, || {
            let udf = PySparkUdfPayload::load(py, &self.payload)?;
            let udf = match self.kind {
                PySparkUdfKind::Batch => {
                    PySpark::batch_udf(py, udf, &self.input_types, &self.output_type, &self.config)?
                }
                PySparkUdfKind::ArrowBatch => PySpark::arrow_batch_udf(py, udf, &self.config)?,
                PySparkUdfKind::ScalarPandas => PySpark::scalar_pandas_udf(py, udf, &self.config)?,
                PySparkUdfKind::ScalarPandasIter => {
                    return Err(PyUdfError::internal(
                        "scalar iterator UDF requires partition stream execution",
                    ));
                }
                // Arrow-native: no Pandas conversion, pass Arrow arrays directly
                PySparkUdfKind::ScalarArrow => PySpark::scalar_arrow_udf(py, udf, &self.config)?,
                PySparkUdfKind::ScalarArrowIter => {
                    PySpark::scalar_arrow_iter_udf(py, udf, &self.config)?
                }
            };
            Ok(udf.unbind())
        })?;
        Ok(udf.clone_ref(py))
    }
}

impl ScalarUDFImpl for PySparkUDF {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        if matches!(
            self.kind,
            PySparkUdfKind::ScalarPandas | PySparkUdfKind::ScalarPandasIter
        ) || (self.kind == PySparkUdfKind::ArrowBatch
            && self.config.python_udf_pandas_conversion_enabled)
        {
            self.config.validate_pandas_timestamp_timezone(
                self.input_types
                    .iter()
                    .chain(std::iter::once(&self.output_type)),
            )?;
        }
        Ok(Arc::new(Field::new(
            self.name(),
            self.output_type.clone(),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args, number_rows, ..
        } = args;
        let args: Vec<ArrayRef> = ColumnarValue::values_to_arrays(&args)?;
        let udf = with_blocking_python(|py| self.udf(py))?;
        let large_var_types = self.config.arrow_use_large_var_types;
        let array = call_py_array_udf(&self.output_type, |py| {
            udf.call1(py, (args.try_to_py(py, large_var_types)?, number_rows))
        })?;
        Ok(ColumnarValue::Array(array))
    }
}
