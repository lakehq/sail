// SPDX-License-Identifier: Apache-2.0

use std::fmt::Debug;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayData, ArrayRef, make_array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result, ScalarValue, internal_err};
use datafusion::logical_expr::{Accumulator, Signature, Volatility};
use datafusion_expr::AggregateUDFImpl;
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use pyo3::{Py, PyAny, Python};
use sail_common_datafusion::array::record_batch::{
    cast_array_positionally_recursively, normalize_array_timestamps_to_utc,
};
use sail_common_datafusion::schema::PySparkWireOptions;

use crate::accumulator::{BatchAggregateAccumulator, BatchAggregator};
use crate::cereal::pyspark_udf::PySparkUdfPayload;
use crate::config::PySparkUdfConfig;
use crate::conversion::{TryFromPy, TryToPy};
use crate::error::PyUdfResult;
use crate::lazy::LazyPyObject;
use crate::python::spark::PySpark;
use crate::python::with_blocking_python;

// Distinguishes Pandas (202) vs Arrow-native (252) grouped aggregate UDFs
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PySparkGroupAggKind {
    Pandas,
    Arrow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PySparkAggregateMode {
    Grouped,
    Window,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PySparkGroupAggregateUDF {
    signature: Signature,
    kind: PySparkGroupAggKind,
    mode: PySparkAggregateMode,
    name: String,
    payload: Vec<u8>,
    deterministic: bool,
    input_names: Vec<String>,
    input_types: Vec<DataType>,
    output_type: DataType,
    config: Arc<PySparkUdfConfig>,
    /// Number of arguments the Python function actually accepts. When a dummy
    /// argument has been injected (0-arg UDF), this is 0 while `input_types`
    /// contains the dummy Int64 type.
    actual_arg_count: usize,
    udf: LazyPyObject,
}

impl PySparkGroupAggregateUDF {
    #[expect(clippy::too_many_arguments)]
    pub fn new(
        kind: PySparkGroupAggKind,
        mode: PySparkAggregateMode,
        name: String,
        payload: Vec<u8>,
        deterministic: bool,
        input_names: Vec<String>,
        input_types: Vec<DataType>,
        output_type: DataType,
        config: Arc<PySparkUdfConfig>,
        actual_arg_count: usize,
    ) -> Self {
        let signature = Signature::exact(
            input_types.clone(),
            match deterministic {
                true => Volatility::Immutable,
                false => Volatility::Volatile,
            },
        );
        Self {
            signature,
            kind,
            mode,
            name,
            payload,
            deterministic,
            input_names,
            input_types,
            output_type,
            config,
            actual_arg_count,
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

    pub fn kind(&self) -> PySparkGroupAggKind {
        self.kind
    }

    pub fn mode(&self) -> PySparkAggregateMode {
        self.mode
    }

    pub fn actual_arg_count(&self) -> usize {
        self.actual_arg_count
    }

    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    pub fn deterministic(&self) -> bool {
        self.deterministic
    }

    pub fn input_names(&self) -> &[String] {
        &self.input_names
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
            let loaded = PySparkUdfPayload::load(py, &self.payload, &self.config)?;
            let wrapped = match self.kind {
                // Pandas path: wraps Arrow → named Pandas Series → user func → Arrow
                PySparkGroupAggKind::Pandas => {
                    PySpark::group_agg_udf(py, loaded, self.input_names.clone(), &self.config)?
                }
                // Arrow path: passes Arrow arrays directly to user func
                PySparkGroupAggKind::Arrow => {
                    PySpark::group_agg_arrow_udf(py, loaded, &self.config)?
                }
            };
            Ok(wrapped.unbind())
        })?;
        Ok(udf.clone_ref(py))
    }

    fn batch_accumulator(&self) -> Result<BatchAggregateAccumulator> {
        let udf = with_blocking_python(|py| self.udf(py))?;
        let aggregator = Box::new(PySparkGroupAggregator {
            udf,
            output_type: self.output_type.clone(),
            wire_options: self.config.wire_options(),
        });
        Ok(BatchAggregateAccumulator::new(
            self.input_types.clone(),
            self.output_type.clone(),
            aggregator,
            self.actual_arg_count,
        ))
    }
}

impl AggregateUDFImpl for PySparkGroupAggregateUDF {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!("`return_type` should not be called; `return_field` is used instead")
    }

    fn return_field(&self, _arg_fields: &[FieldRef]) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(
            self.name(),
            self.output_type.clone(),
            true,
        )))
    }

    fn accumulator(&self, _acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(self.batch_accumulator()?))
    }

    fn default_value(&self, data_type: &DataType) -> Result<ScalarValue> {
        match self.mode {
            // Optimizer defaults must not execute Python. Empty windows are evaluated at runtime.
            PySparkAggregateMode::Grouped => ScalarValue::try_from(data_type),
            PySparkAggregateMode::Window => self.batch_accumulator()?.evaluate(),
        }
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        BatchAggregateAccumulator::state_fields(args)
    }
}

struct PySparkGroupAggregator {
    udf: Py<PyAny>,
    output_type: DataType,
    wire_options: PySparkWireOptions,
}

impl BatchAggregator for PySparkGroupAggregator {
    fn call(&self, args: &[ArrayRef]) -> Result<ArrayRef> {
        let data = with_blocking_python(|py| -> PyUdfResult<_> {
            let output = self
                .udf
                .call1(py, (args.try_to_py(py, &self.wire_options)?,))?;
            Ok(ArrayData::try_from_py(py, &output)?)
        })?;
        let array = normalize_array_timestamps_to_utc(&make_array(data))?;
        let array = cast_array_positionally_recursively(&array, &self.output_type)?;
        Ok(array)
    }
}
