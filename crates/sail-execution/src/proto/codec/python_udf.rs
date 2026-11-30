// SPDX-License-Identifier: Apache-2.0

use std::any::Any;
use std::sync::Arc;

use datafusion::common::{Result, plan_datafusion_err, plan_err};
use sail_common_datafusion::udf::StreamUDF;
use sail_python_udf::config::PySparkUdfConfig;
use sail_python_udf::udf::pyspark_map_iter_udf::{PySparkMapIterKind, PySparkMapIterUDF};
use sail_python_udf::udf::pyspark_scalar_iter_udf::PySparkScalarPandasIterUDF;
use sail_python_udf::udf::pyspark_udaf::PySparkGroupAggKind;
use sail_python_udf::udf::pyspark_udf::PySparkUdfKind;
use sail_python_udf::udf::pyspark_udtf::{PySparkUDTF, PySparkUdtfKind};

use super::RemoteExecutionCodec;
use crate::plan::r#gen;
use crate::plan::r#gen::ExtendedStreamUdf;
use crate::plan::r#gen::extended_stream_udf::StreamUdfKind;
use crate::proto::decode::try_decode_schema;
use crate::proto::encode::try_encode_schema;

impl RemoteExecutionCodec {
    pub(super) fn try_decode_stream_udf(
        &self,
        udf: &ExtendedStreamUdf,
    ) -> Result<Arc<dyn StreamUDF>> {
        let ExtendedStreamUdf { stream_udf_kind } = udf;
        let stream_udf_kind = match stream_udf_kind {
            Some(x) => x,
            None => return plan_err!("ExtendedStreamUdf: no UDF found"),
        };
        let udf: Arc<dyn StreamUDF> = match stream_udf_kind {
            StreamUdfKind::PySparkScalarPandasIter(r#gen::PySparkScalarPandasIterUdf {
                name,
                payload,
                output_schema,
                config,
            }) => {
                let config = config.as_ref().ok_or_else(|| {
                    plan_datafusion_err!("missing config for PySparkScalarPandasIterUDF")
                })?;
                Arc::new(PySparkScalarPandasIterUDF::try_new(
                    name.clone(),
                    payload.clone(),
                    Arc::new(try_decode_schema(output_schema)?),
                    Arc::new(self.try_decode_pyspark_udf_config(config)?),
                )?)
            }
            StreamUdfKind::PySparkMapIter(r#gen::PySparkMapIterUdf {
                kind,
                name,
                payload,
                input_names,
                output_schema,
                config,
            }) => {
                let kind = self.try_decode_pyspark_map_iter_kind(*kind)?;
                let output_schema = try_decode_schema(output_schema)?;
                let config = match config {
                    Some(config) => self.try_decode_pyspark_udf_config(config)?,
                    None => return plan_err!("missing config for PySparkMapIterUDF"),
                };
                Arc::new(PySparkMapIterUDF::new(
                    kind,
                    name.clone(),
                    payload.clone(),
                    input_names.clone(),
                    Arc::new(output_schema),
                    Arc::new(config),
                ))
            }
            StreamUdfKind::PySparkUdtf(r#gen::PySparkUdtf {
                kind,
                name,
                payload,
                input_names,
                input_types,
                passthrough_columns,
                function_return_type,
                function_output_names,
                deterministic,
                config,
            }) => {
                let kind = self.try_decode_pyspark_udtf_kind(*kind)?;
                let input_types = input_types
                    .iter()
                    .map(|x| super::values::try_decode_data_type(x))
                    .collect::<Result<Vec<_>>>()?;
                let function_return_type =
                    super::values::try_decode_data_type(function_return_type)?;
                let function_output_names = if function_output_names.is_empty() {
                    None
                } else {
                    Some(function_output_names.clone())
                };
                let config = match config {
                    Some(config) => self.try_decode_pyspark_udf_config(config)?,
                    None => return plan_err!("missing config for PySparkUdtf"),
                };
                Arc::new(PySparkUDTF::try_new(
                    kind,
                    name.clone(),
                    payload.clone(),
                    input_names.clone(),
                    input_types,
                    *passthrough_columns as usize,
                    function_return_type,
                    function_output_names,
                    *deterministic,
                    Arc::new(config),
                )?)
            }
        };
        Ok(udf)
    }

    pub(super) fn try_encode_stream_udf(&self, udf: &dyn StreamUDF) -> Result<ExtendedStreamUdf> {
        let udf = udf as &dyn Any;
        let stream_udf_kind = if let Some(func) = udf.downcast_ref::<PySparkScalarPandasIterUDF>() {
            StreamUdfKind::PySparkScalarPandasIter(r#gen::PySparkScalarPandasIterUdf {
                name: func.name().to_string(),
                payload: func.payload().to_vec(),
                output_schema: try_encode_schema(func.output_schema().as_ref())?,
                config: Some(self.try_encode_pyspark_udf_config(func.config())?),
            })
        } else if let Some(func) = udf.downcast_ref::<PySparkMapIterUDF>() {
            let kind = self.try_encode_pyspark_map_iter_kind(func.kind())?;
            let output_schema = try_encode_schema(func.output_schema().as_ref())?;
            let config = self.try_encode_pyspark_udf_config(func.config())?;
            StreamUdfKind::PySparkMapIter(r#gen::PySparkMapIterUdf {
                kind,
                name: func.name().to_string(),
                payload: func.payload().to_vec(),
                input_names: func.input_names().to_vec(),
                output_schema,
                config: Some(config),
            })
        } else if let Some(func) = udf.downcast_ref::<PySparkUDTF>() {
            let kind = self.try_encode_pyspark_udtf_kind(func.kind())?;
            let input_types = func
                .input_types()
                .iter()
                .map(super::values::try_encode_data_type)
                .collect::<Result<Vec<_>>>()?;
            let function_return_type =
                super::values::try_encode_data_type(func.function_return_type())?;
            let function_output_names = func
                .function_output_names()
                .as_ref()
                .map(|x| x.to_vec())
                .unwrap_or_default();
            let config = self.try_encode_pyspark_udf_config(func.config())?;
            StreamUdfKind::PySparkUdtf(r#gen::PySparkUdtf {
                kind,
                name: func.name().to_string(),
                payload: func.payload().to_vec(),
                input_names: func.input_names().to_vec(),
                input_types,
                passthrough_columns: func.passthrough_columns() as u64,
                function_return_type,
                function_output_names,
                deterministic: func.deterministic(),
                config: Some(config),
            })
        } else {
            return plan_err!("unknown StreamUDF type");
        };
        Ok(ExtendedStreamUdf {
            stream_udf_kind: Some(stream_udf_kind),
        })
    }

    pub(super) fn try_decode_pyspark_udf_kind(&self, kind: i32) -> Result<PySparkUdfKind> {
        let kind = r#gen::PySparkUdfKind::try_from(kind)
            .map_err(|e| plan_datafusion_err!("failed to decode pyspark UDF kind: {e}"))?;
        let kind = match kind {
            r#gen::PySparkUdfKind::Batch => PySparkUdfKind::Batch,
            r#gen::PySparkUdfKind::ArrowBatch => PySparkUdfKind::ArrowBatch,
            r#gen::PySparkUdfKind::ScalarPandas => PySparkUdfKind::ScalarPandas,
            r#gen::PySparkUdfKind::ScalarPandasIter => PySparkUdfKind::ScalarPandasIter,
            // Spark 4.0 Arrow-native scalar UDF kinds
            r#gen::PySparkUdfKind::ScalarArrow => PySparkUdfKind::ScalarArrow,
            r#gen::PySparkUdfKind::ScalarArrowIter => PySparkUdfKind::ScalarArrowIter,
        };
        Ok(kind)
    }

    pub(super) fn try_encode_pyspark_udf_kind(&self, kind: PySparkUdfKind) -> Result<i32> {
        let kind = match kind {
            PySparkUdfKind::Batch => r#gen::PySparkUdfKind::Batch,
            PySparkUdfKind::ArrowBatch => r#gen::PySparkUdfKind::ArrowBatch,
            PySparkUdfKind::ScalarPandas => r#gen::PySparkUdfKind::ScalarPandas,
            PySparkUdfKind::ScalarPandasIter => r#gen::PySparkUdfKind::ScalarPandasIter,
            PySparkUdfKind::ScalarArrow => r#gen::PySparkUdfKind::ScalarArrow,
            PySparkUdfKind::ScalarArrowIter => r#gen::PySparkUdfKind::ScalarArrowIter,
        };
        Ok(kind as i32)
    }

    // Decode/encode grouped aggregate UDF kind (Pandas vs Arrow)
    pub(super) fn try_decode_pyspark_group_agg_kind(
        &self,
        kind: i32,
    ) -> Result<PySparkGroupAggKind> {
        let kind = r#gen::PySparkGroupAggKind::try_from(kind)
            .map_err(|e| plan_datafusion_err!("failed to decode pyspark group agg kind: {e}"))?;
        let kind = match kind {
            r#gen::PySparkGroupAggKind::Pandas => PySparkGroupAggKind::Pandas,
            r#gen::PySparkGroupAggKind::Arrow => PySparkGroupAggKind::Arrow,
        };
        Ok(kind)
    }

    pub(super) fn try_encode_pyspark_group_agg_kind(
        &self,
        kind: PySparkGroupAggKind,
    ) -> Result<i32> {
        let kind = match kind {
            PySparkGroupAggKind::Pandas => r#gen::PySparkGroupAggKind::Pandas,
            PySparkGroupAggKind::Arrow => r#gen::PySparkGroupAggKind::Arrow,
        };
        Ok(kind as i32)
    }

    fn try_decode_pyspark_map_iter_kind(&self, kind: i32) -> Result<PySparkMapIterKind> {
        let kind = r#gen::PySparkMapIterKind::try_from(kind)
            .map_err(|e| plan_datafusion_err!("failed to decode pyspark map iter kind: {e}"))?;
        let kind = match kind {
            r#gen::PySparkMapIterKind::Arrow => PySparkMapIterKind::Arrow,
            r#gen::PySparkMapIterKind::Pandas => PySparkMapIterKind::Pandas,
        };
        Ok(kind)
    }

    fn try_encode_pyspark_map_iter_kind(&self, kind: PySparkMapIterKind) -> Result<i32> {
        let kind = match kind {
            PySparkMapIterKind::Arrow => r#gen::PySparkMapIterKind::Arrow,
            PySparkMapIterKind::Pandas => r#gen::PySparkMapIterKind::Pandas,
        };
        Ok(kind as i32)
    }

    fn try_decode_pyspark_udtf_kind(&self, kind: i32) -> Result<PySparkUdtfKind> {
        let kind = r#gen::PySparkUdtfKind::try_from(kind)
            .map_err(|e| plan_datafusion_err!("failed to decode pyspark UDTF kind: {e}"))?;
        let kind = match kind {
            r#gen::PySparkUdtfKind::Table => PySparkUdtfKind::Table,
            r#gen::PySparkUdtfKind::ArrowTable => PySparkUdtfKind::ArrowTable,
        };
        Ok(kind)
    }

    fn try_encode_pyspark_udtf_kind(&self, kind: PySparkUdtfKind) -> Result<i32> {
        let kind = match kind {
            PySparkUdtfKind::Table => r#gen::PySparkUdtfKind::Table,
            PySparkUdtfKind::ArrowTable => r#gen::PySparkUdtfKind::ArrowTable,
        };
        Ok(kind as i32)
    }

    pub(super) fn try_decode_pyspark_udf_config(
        &self,
        config: &r#gen::PySparkUdfConfig,
    ) -> Result<PySparkUdfConfig> {
        let config = PySparkUdfConfig {
            session_timezone: config.session_timezone.clone(),
            pandas_window_bound_types: config.pandas_window_bound_types.clone(),
            pandas_grouped_map_assign_columns_by_name: config
                .pandas_grouped_map_assign_columns_by_name,
            pandas_convert_to_arrow_array_safely: config.pandas_convert_to_arrow_array_safely,
            arrow_max_records_per_batch: config.arrow_max_records_per_batch as usize,
            python_udf_pandas_conversion_enabled: config.python_udf_pandas_conversion_enabled,
            python_udtf_pandas_conversion_enabled: config.python_udtf_pandas_conversion_enabled,
            python_udf_pandas_int_to_decimal_coercion_enabled: config
                .python_udf_pandas_int_to_decimal_coercion_enabled,
            binary_as_bytes: config.binary_as_bytes,
            python_udf_pandas_prefer_int_extension_dtype: config
                .python_udf_pandas_prefer_int_extension_dtype,
            arrow_use_large_var_types: config.arrow_use_large_var_types,
        };
        Ok(config)
    }

    pub(super) fn try_encode_pyspark_udf_config(
        &self,
        config: &PySparkUdfConfig,
    ) -> Result<r#gen::PySparkUdfConfig> {
        let config = r#gen::PySparkUdfConfig {
            session_timezone: config.session_timezone.clone(),
            pandas_window_bound_types: config.pandas_window_bound_types.clone(),
            pandas_grouped_map_assign_columns_by_name: config
                .pandas_grouped_map_assign_columns_by_name,
            pandas_convert_to_arrow_array_safely: config.pandas_convert_to_arrow_array_safely,
            arrow_max_records_per_batch: config.arrow_max_records_per_batch as u64,
            python_udf_pandas_conversion_enabled: config.python_udf_pandas_conversion_enabled,
            python_udtf_pandas_conversion_enabled: config.python_udtf_pandas_conversion_enabled,
            python_udf_pandas_int_to_decimal_coercion_enabled: config
                .python_udf_pandas_int_to_decimal_coercion_enabled,
            binary_as_bytes: config.binary_as_bytes,
            python_udf_pandas_prefer_int_extension_dtype: config
                .python_udf_pandas_prefer_int_extension_dtype,
            arrow_use_large_var_types: config.arrow_use_large_var_types,
        };
        Ok(config)
    }
}
