// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, FieldRef, Schema, SchemaRef};
use datafusion::catalog::TableFunctionImpl;
use datafusion::datasource::TableProvider;
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion_common::{exec_err, plan_err};
use datafusion_expr::Expr;
use educe::Educe;
use sail_common_datafusion::udf::StreamUDF;

use crate::cereal::pyspark_udtf::PySparkUdtfPayload;
use crate::config::PySparkUdfConfig;
use crate::error::PyUdfResult;
use crate::python::spark::PySpark;
use crate::python::with_blocking_python;
use crate::stream::PyMapStream;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Hash)]
pub enum PySparkUdtfKind {
    Table,
    ArrowTable,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Educe)]
#[educe(PartialOrd)]
pub struct PySparkUDTF {
    kind: PySparkUdtfKind,
    name: String,
    payload: Vec<u8>,
    /// The fields of columns in the input batch, preserving full Arrow `Field` metadata.
    input_fields: Vec<FieldRef>,
    /// The names of columns in the input batch.
    input_names: Vec<String>,
    /// The data types of columns in the input batch.
    input_types: Vec<DataType>,
    /// The number of passthrough columns in the input batch.
    /// This is also the start position of the UDTF arguments in the input batch.
    /// The input batch contains the passthrough columns, followed by the UDTF arguments.
    passthrough_columns: usize,
    /// The UDTF return type. This can only be a struct type.
    function_return_type: DataType,
    /// The optional names to override the field names in the UDTF return type.
    function_output_names: Option<Vec<String>>,
    deterministic: bool,
    config: Arc<PySparkUdfConfig>,
    /// The output schema of the UDTF output stream.
    /// The output batch contains the passthrough non-argument columns from the input batch,
    /// followed by the columns of the UDTF output.
    #[educe(PartialOrd(ignore))]
    output_schema: SchemaRef,
}

impl PySparkUDTF {
    #[expect(clippy::too_many_arguments)]
    pub fn try_new(
        kind: PySparkUdtfKind,
        name: String,
        payload: Vec<u8>,
        input_fields: Vec<FieldRef>,
        passthrough_columns: usize,
        function_return_type: DataType,
        function_output_names: Option<Vec<String>>,
        deterministic: bool,
        config: Arc<PySparkUdfConfig>,
    ) -> Result<Self> {
        let Some(passthrough_slice) = input_fields.get(..passthrough_columns) else {
            return plan_err!(
                "The number of input columns ({}) is less than the number of passthrough columns ({}).",
                input_fields.len(),
                passthrough_columns
            );
        };
        let input_names = input_fields
            .iter()
            .map(|f| f.name().clone())
            .collect::<Vec<_>>();
        let input_types = input_fields
            .iter()
            .map(|f| f.data_type().clone())
            .collect::<Vec<_>>();
        let function_return_fields = match &function_return_type {
            DataType::Struct(fields) => fields.to_vec(),
            _ => {
                // The PySpark unit test expects the exact error message here.
                return plan_err!(
                    "Invalid Python user-defined table function return type. Expect a struct type, but got {}.",
                    &function_return_type
                );
            }
        };
        let function_return_fields = if let Some(names) = &function_output_names {
            if names.len() != function_return_fields.len() {
                return plan_err!(
                    "The number of function output names ({}) does not match the number of function return fields ({}).",
                    names.len(),
                    function_return_fields.len()
                );
            }
            function_return_fields
                .into_iter()
                .zip(names.iter())
                .map(|(field, name)| Arc::new(field.as_ref().clone().with_name(name)))
                .collect()
        } else {
            function_return_fields
        };
        let output_fields = passthrough_slice
            .iter()
            .map(|field| Arc::new(field.as_ref().clone().with_nullable(true)))
            .chain(function_return_fields)
            .collect::<Vec<_>>();
        Ok(Self {
            kind,
            name,
            payload,
            input_fields,
            input_names,
            input_types,
            passthrough_columns,
            function_return_type,
            function_output_names,
            output_schema: Arc::new(Schema::new(output_fields)),
            deterministic,
            config,
        })
    }

    pub fn kind(&self) -> PySparkUdtfKind {
        self.kind
    }

    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    pub fn input_fields(&self) -> &[FieldRef] {
        &self.input_fields
    }

    pub fn input_names(&self) -> &[String] {
        &self.input_names
    }

    pub fn input_types(&self) -> &[DataType] {
        &self.input_types
    }

    pub fn passthrough_columns(&self) -> usize {
        self.passthrough_columns
    }

    pub fn function_return_type(&self) -> &DataType {
        &self.function_return_type
    }

    pub fn function_output_names(&self) -> Option<&[String]> {
        self.function_output_names.as_deref()
    }

    pub fn deterministic(&self) -> bool {
        self.deterministic
    }

    pub fn config(&self) -> &Arc<PySparkUdfConfig> {
        &self.config
    }
}

impl TableFunctionImpl for PySparkUDTF {
    fn call(&self, _: &[Expr]) -> Result<Arc<dyn TableProvider>> {
        exec_err!("Python UDTF should not be called as a table function")
    }
}

impl StreamUDF for PySparkUDTF {
    fn name(&self) -> &str {
        &self.name
    }

    fn output_schema(&self) -> SchemaRef {
        self.output_schema.clone()
    }

    fn invoke(
        &self,
        input: SendableRecordBatchStream,
        _context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let function = with_blocking_python(|py| -> PyUdfResult<_> {
            let udtf = PySparkUdtfPayload::load(py, &self.payload)?;
            let udtf = match self.kind {
                PySparkUdtfKind::Table => PySpark::table_udf(
                    py,
                    udtf,
                    &self.input_types,
                    self.passthrough_columns,
                    &self.output_schema,
                    &self.config,
                )?,
                PySparkUdtfKind::ArrowTable => PySpark::arrow_table_udf(
                    py,
                    udtf,
                    &self.input_names,
                    &self.input_types,
                    self.passthrough_columns,
                    &self.output_schema,
                    &self.config,
                )?,
            };
            Ok(udtf.unbind())
        })?;
        Ok(Box::pin(PyMapStream::new(
            input,
            function,
            self.output_schema.clone(),
            self.config.arrow_use_large_var_types,
        )))
    }
}
