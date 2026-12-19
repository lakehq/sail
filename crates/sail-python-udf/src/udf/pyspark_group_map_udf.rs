// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{ArrayData, ArrayRef, make_array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::logical_expr::{Accumulator, Signature, Volatility};
use datafusion_common::{Result, internal_err};
use datafusion_expr::AggregateUDFImpl;
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use pyo3::{Py, PyAny, Python};
use sail_common_datafusion::array::record_batch::{
    cast_array_positionally_recursively, normalize_array_timestamps_to_utc,
};
use sail_common_datafusion::schema::PySparkWireOptions;

use crate::accumulator::{BatchAggregateAccumulator, BatchAggregator};
use crate::array::{build_singleton_list_array, get_list_field};
use crate::cereal::pyspark_udf::PySparkUdfPayload;
use crate::config::PySparkUdfConfig;
use crate::conversion::{TryFromPy, TryToPy};
use crate::error::PyUdfResult;
use crate::lazy::LazyPyObject;
use crate::python::spark::PySpark;
use crate::python::with_blocking_python;

/// Mode flags describing the variant of a GroupMap UDF.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PySparkGroupMapMode {
    /// Whether the UDF uses pandas DataFrames (true) or Arrow RecordBatches (false).
    pub is_pandas: bool,
    /// Whether the UDF is the iterator variant that receives/yields multiple batches.
    pub is_iter: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PySparkGroupMapUDF {
    signature: Signature,
    name: String,
    payload: Vec<u8>,
    deterministic: bool,
    input_names: Vec<String>,
    input_types: Vec<DataType>,
    output_type: DataType,
    mode: PySparkGroupMapMode,
    config: Arc<PySparkUdfConfig>,
    udf: LazyPyObject,
}

impl PySparkGroupMapUDF {
    pub fn new(
        name: String,
        payload: Vec<u8>,
        deterministic: bool,
        input_names: Vec<String>,
        input_types: Vec<DataType>,
        output_type: DataType,
        mode: PySparkGroupMapMode,
        config: Arc<PySparkUdfConfig>,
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
            name,
            payload,
            deterministic,
            input_names,
            input_types,
            output_type,
            config,
            mode,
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

    pub fn is_pandas(&self) -> bool {
        self.mode.is_pandas
    }

    pub fn is_iter(&self) -> bool {
        self.mode.is_iter
    }

    pub fn config(&self) -> &Arc<PySparkUdfConfig> {
        &self.config
    }

    fn udf(&self, py: Python) -> Result<Py<PyAny>> {
        let udf = self.udf.get_or_try_init(py, || {
            let udf = PySparkUdfPayload::load(py, &self.payload, &self.config)?;
            Ok(PySpark::group_map_udf(
                py,
                udf,
                self.input_names.clone(),
                self.is_pandas(),
                self.is_iter(),
                &self.config,
            )?
            .unbind())
        })?;
        Ok(udf.clone_ref(py))
    }
}

impl AggregateUDFImpl for PySparkGroupMapUDF {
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
        let field = get_list_field(&self.output_type)?;
        let udf = with_blocking_python(|py| self.udf(py))?;
        let aggregator = Box::new(PySparkGroupMapper {
            udf,
            field,
            wire_options: self.config.wire_options(),
        });
        Ok(Box::new(BatchAggregateAccumulator::new(
            self.input_types.clone(),
            self.output_type.clone(),
            aggregator,
            self.input_types.len(), // all inputs are real (no dummy)
        )))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        BatchAggregateAccumulator::state_fields(args)
    }
}

struct PySparkGroupMapper {
    udf: Py<PyAny>,
    field: FieldRef,
    wire_options: PySparkWireOptions,
}

impl BatchAggregator for PySparkGroupMapper {
    fn call(&self, args: &[ArrayRef]) -> Result<ArrayRef> {
        let data = with_blocking_python(|py| -> PyUdfResult<_> {
            let output = self
                .udf
                .call1(py, (args.try_to_py(py, &self.wire_options)?,))?;
            Ok(ArrayData::try_from_py(py, &output)?)
        })?;
        let array = normalize_array_timestamps_to_utc(&make_array(data))?;
        let array = cast_array_positionally_recursively(&array, self.field.data_type())?;
        Ok(build_singleton_list_array(array))
    }
}
