// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;

use datafusion::arrow::datatypes::DataType;
use pyo3::{pyclass, pymethods};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::error::CommonResult;

use crate::error::{PyUdfError, PyUdfResult};

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
#[pyclass(frozen, from_py_object)]
pub struct PySparkUdfConfig {
    #[pyo3(get)]
    pub session_timezone: String,
    #[pyo3(get, name = "window_bound_types")]
    pub pandas_window_bound_types: Option<String>,
    #[pyo3(get, name = "assign_columns_by_name")]
    pub pandas_grouped_map_assign_columns_by_name: bool,
    #[pyo3(get, name = "arrow_convert_safely")]
    pub pandas_convert_to_arrow_array_safely: bool,
    #[pyo3(get)]
    pub arrow_max_records_per_batch: usize,
    #[pyo3(get)]
    pub arrow_use_large_var_types: bool,
    #[pyo3(get)]
    pub python_udf_pandas_conversion_enabled: bool,
    #[pyo3(get)]
    pub python_udtf_pandas_conversion_enabled: bool,
    #[pyo3(get)]
    pub python_udf_pandas_int_to_decimal_coercion_enabled: bool,
    #[pyo3(get)]
    pub python_udf_pandas_prefer_int_extension_dtype: bool,
    #[pyo3(get)]
    pub binary_as_bytes: bool,
}

impl Default for PySparkUdfConfig {
    fn default() -> Self {
        Self {
            session_timezone: "UTC".to_string(),
            pandas_window_bound_types: None,
            pandas_grouped_map_assign_columns_by_name: true,
            pandas_convert_to_arrow_array_safely: false,
            arrow_max_records_per_batch: 10000,
            arrow_use_large_var_types: false,
            python_udf_pandas_conversion_enabled: false,
            python_udtf_pandas_conversion_enabled: false,
            python_udf_pandas_int_to_decimal_coercion_enabled: false,
            python_udf_pandas_prefer_int_extension_dtype: false,
            binary_as_bytes: true,
        }
    }
}

impl PySparkUdfConfig {
    pub fn with_session_timezone(self, raw_id: &str) -> CommonResult<Self> {
        let spark_tz = SparkTimeZone::parse(raw_id)?;
        Ok(self.with_parsed_session_timezone(raw_id, spark_tz))
    }

    pub fn with_parsed_session_timezone(mut self, raw_id: &str, spark_tz: SparkTimeZone) -> Self {
        self.session_timezone = spark_tz
            .pyarrow_tz_label(raw_id)
            .unwrap_or(Cow::Borrowed(raw_id))
            .into_owned();
        self
    }

    pub fn with_pandas_window_bound_types(mut self, value: Option<String>) -> Self {
        self.pandas_window_bound_types = value;
        self
    }

    /// Converts the configuration to a list of key-value pairs,
    /// so that it can be read by `worker.py` in PySpark.
    /// Missing values are not included.
    ///
    /// For Spark-only time zones unrecognized by PyArrow/zoneinfo/pytz (such as
    /// sub-minute fixed offsets or `SystemV/*DT`), sends `"UTC"` to PySpark's
    /// `RunnerConf` so internal serializer setup does not raise raw `pytz`
    /// errors before Sail's explicit Option 1A rejection runs for Pandas UDFs
    /// that touch `TIMESTAMP` inputs or outputs.
    pub fn to_key_value_pairs(&self) -> Vec<(String, String)> {
        let mut out = vec![];
        out.push((
            "spark.sql.session.timeZone".to_string(),
            self.pyarrow_tz_label().unwrap_or_else(|| "UTC".to_string()),
        ));
        if let Some(value) = &self.pandas_window_bound_types {
            out.push(("pandas_window_bound_types".to_string(), value.clone()));
        }
        out.push((
            "spark.sql.legacy.execution.pandas.groupedMap.assignColumnsByName".to_string(),
            self.pandas_grouped_map_assign_columns_by_name.to_string(),
        ));
        out.push((
            "spark.sql.execution.pandas.convertToArrowArraySafely".to_string(),
            self.pandas_convert_to_arrow_array_safely.to_string(),
        ));
        out.push((
            "spark.sql.execution.arrow.maxRecordsPerBatch".to_string(),
            self.arrow_max_records_per_batch.to_string(),
        ));
        out.push((
            "spark.sql.execution.arrow.useLargeVarTypes".to_string(),
            self.arrow_use_large_var_types.to_string(),
        ));
        out.push((
            "spark.sql.legacy.execution.pythonUDF.pandas.conversion.enabled".to_string(),
            self.python_udf_pandas_conversion_enabled.to_string(),
        ));
        out.push((
            "spark.sql.legacy.execution.pythonUDTF.pandas.conversion.enabled".to_string(),
            self.python_udtf_pandas_conversion_enabled.to_string(),
        ));
        out.push((
            "spark.sql.execution.pythonUDF.pandas.intToDecimalCoercionEnabled".to_string(),
            self.python_udf_pandas_int_to_decimal_coercion_enabled
                .to_string(),
        ));
        out.push((
            "spark.sql.execution.pythonUDF.pandas.preferIntExtensionDtype".to_string(),
            self.python_udf_pandas_prefer_int_extension_dtype
                .to_string(),
        ));
        out.push((
            "spark.sql.execution.pyspark.binaryAsBytes".to_string(),
            self.binary_as_bytes.to_string(),
        ));
        out
    }

    /// Validates that `session_timezone` is supported by PyArrow/zoneinfo/pytz
    /// whenever any UDF input or output type in `types` contains a `TIMESTAMP`
    /// (`Timestamp(_, Some(_))`) value.
    ///
    /// Unrelated passthrough `TIMESTAMP` columns must not be included in `types`.
    pub fn validate_pandas_timestamp_timezone<'a>(
        &self,
        types: impl IntoIterator<Item = &'a DataType>,
    ) -> PyUdfResult<()> {
        if self.pyarrow_tz_label().is_some() {
            return Ok(());
        }
        if types.into_iter().any(data_type_has_timestamp_tz) {
            return Err(PyUdfError::invalid(format!(
                "session time zone '{}' is not supported for Pandas UDF TIMESTAMP values \
                 because PyArrow/zoneinfo does not recognize it",
                self.session_timezone
            )));
        }
        Ok(())
    }
}

fn data_type_has_timestamp_tz(data_type: &DataType) -> bool {
    match data_type {
        DataType::Timestamp(_, Some(_)) => true,
        DataType::Struct(fields) => fields
            .iter()
            .any(|f| data_type_has_timestamp_tz(f.data_type())),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::ListView(field)
        | DataType::LargeListView(field)
        | DataType::Map(field, _) => data_type_has_timestamp_tz(field.data_type()),
        DataType::Dictionary(_, value) => data_type_has_timestamp_tz(value),
        DataType::RunEndEncoded(_, values) => data_type_has_timestamp_tz(values.data_type()),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| data_type_has_timestamp_tz(f.data_type())),
        _ => false,
    }
}

#[pymethods]
impl PySparkUdfConfig {
    /// Returns the PyArrow-compatible timezone label for `session_timezone`, or `None` for
    /// Spark-only zones that PyArrow/zoneinfo/pytz cannot represent (e.g. sub-minute fixed
    /// offsets like `+05:30:45` and `SystemV/*DT`).
    pub fn pyarrow_tz_label(&self) -> Option<String> {
        SparkTimeZone::parse(&self.session_timezone)
            .ok()
            .and_then(|tz| {
                tz.pyarrow_tz_label(&self.session_timezone)
                    .map(Cow::into_owned)
            })
    }
}
