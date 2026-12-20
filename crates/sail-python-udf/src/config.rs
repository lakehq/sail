// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::sync::Arc;

use pyo3::{pyclass, pymethods};
use sail_common::datetime::timezone::SparkTimeZone;
use sail_common::error::CommonResult;
use sail_common_datafusion::schema::PySparkWireOptions;

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
#[pyclass(frozen, from_py_object)]
pub struct PySparkUdfConfig {
    #[pyo3(get)]
    pub session_timezone: String,
    /// External constraint: PyArrow's C++ `tzdb` raises `ArrowInvalid` on sub-minute fixed
    /// offsets (`+HH:MM:SS`) and the 6 DST `SystemV/*DT` zone IDs, so Arrow schemas use `"UTC"`
    /// while Pandas UDF inputs/outputs localize in `spark.py` using this raw Spark zone ID.
    #[pyo3(get)]
    pub pandas_fallback_timezone: Option<String>,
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
            pandas_fallback_timezone: None,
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

#[pymethods]
impl PySparkUdfConfig {
    #[getter]
    pub fn fallback_timezone(&self) -> Option<&str> {
        self.effective_pandas_fallback_timezone()
    }
}

impl PySparkUdfConfig {
    pub fn with_spark_session_timezone(mut self, raw_id: &str) -> CommonResult<Self> {
        let spark_tz = SparkTimeZone::parse(raw_id)?;
        match spark_tz.pyarrow_tz_label(raw_id) {
            Some(py_tz) => {
                self.session_timezone = py_tz.into_owned();
                self.pandas_fallback_timezone = None;
            }
            None => {
                self.session_timezone = "UTC".to_string();
                self.pandas_fallback_timezone = Some(raw_id.to_string());
            }
        }
        Ok(self)
    }

    pub fn pyarrow_timezone(&self) -> Arc<str> {
        if self.pandas_fallback_timezone.is_some() || self.session_timezone == "UTC" {
            return Arc::from("UTC");
        }
        if let Ok(tz) = SparkTimeZone::parse(&self.session_timezone) {
            return Arc::from(
                tz.pyarrow_tz_label(&self.session_timezone)
                    .unwrap_or(Cow::Borrowed("UTC"))
                    .as_ref(),
            );
        }
        Arc::from(self.session_timezone.as_str())
    }

    pub fn effective_pandas_fallback_timezone(&self) -> Option<&str> {
        if let Some(tz) = self.pandas_fallback_timezone.as_deref() {
            return Some(tz);
        }
        if self.session_timezone != "UTC"
            && let Ok(tz) = SparkTimeZone::parse(&self.session_timezone)
            && tz.pyarrow_tz_label(&self.session_timezone).is_none()
        {
            return Some(self.session_timezone.as_str());
        }
        None
    }

    pub fn wire_options(&self) -> PySparkWireOptions {
        PySparkWireOptions::python_udf(self.pyarrow_timezone(), self.arrow_use_large_var_types)
    }

    pub fn with_pandas_window_bound_types(mut self, value: Option<String>) -> Self {
        self.pandas_window_bound_types = value;
        self
    }

    /// Converts the configuration to a list of key-value pairs,
    /// so that it can be read by `worker.py` in PySpark.
    /// Missing values are not included.
    pub fn to_key_value_pairs(&self) -> Vec<(String, String)> {
        let mut out = vec![];
        out.push((
            "spark.sql.session.timeZone".to_string(),
            self.pyarrow_timezone().to_string(),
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
}
