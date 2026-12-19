// SPDX-License-Identifier: Apache-2.0

use std::ffi::CString;
use std::sync::Arc;

use arrow_pyarrow::{FromPyArrow, ToPyArrow};
use datafusion::arrow::array::{
    Array, ArrayData, ArrayRef, AsArray, DictionaryArray, FixedSizeListArray, GenericListArray,
    MapArray, OffsetSizeTrait, StructArray, downcast_dictionary_array, make_array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::datatypes::{
    DataType, Field, SchemaRef, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::{PyAnyMethods, PyModule, PyModuleMethods};
use pyo3::sync::PyOnceLock;
use pyo3::{Bound, Py, PyAny, PyResult, Python, intern, pyfunction, wrap_pyfunction};
use sail_common::datetime::timezone::SparkTimeZone;

use crate::buffer::PyPassthroughBuffer;
use crate::config::PySparkUdfConfig;
use crate::conversion::TryToPy;
use crate::python::py_init_object;

const MODULE_NAME: &str = "utils.spark";
const MODULE_FILE_NAME: &str = "spark.py";
const MODULE_SOURCE_CODE: &str = include_str!("spark.py");

fn has_timestamp_kind(data_type: &DataType, want_ltz: bool) -> bool {
    match data_type {
        DataType::Timestamp(_, tz) => tz.is_some() == want_ltz,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => has_timestamp_kind(f.data_type(), want_ltz),
        DataType::Struct(fields) => fields
            .iter()
            .any(|f| has_timestamp_kind(f.data_type(), want_ltz)),
        DataType::Dictionary(_, v) => has_timestamp_kind(v, want_ltz),
        _ => false,
    }
}

fn mask_child_nulls(array: &ArrayRef, parent_nulls: &NullBuffer) -> Result<ArrayRef, String> {
    if parent_nulls.len() != array.len() {
        return Ok(Arc::clone(array));
    }
    let combined = NullBuffer::union(Some(parent_nulls), array.nulls());
    if combined.as_ref() == array.nulls() {
        return Ok(Arc::clone(array));
    }
    let data = array
        .to_data()
        .into_builder()
        .nulls(combined)
        .build()
        .map_err(|e| e.to_string())?;
    Ok(make_array(data))
}

fn shift_list_timestamps<O: OffsetSizeTrait>(
    array: &ArrayRef,
    elem_field: &Arc<Field>,
    spark_tz: &SparkTimeZone,
    utc_to_local: bool,
) -> Result<ArrayRef, String> {
    let list = array
        .as_any()
        .downcast_ref::<GenericListArray<O>>()
        .ok_or_else(|| "Failed to downcast GenericListArray".to_string())?;
    let shifted_values = shift_array_timestamps(list.values(), spark_tz, utc_to_local)?;
    let new_field = Arc::new(
        elem_field
            .as_ref()
            .clone()
            .with_data_type(shifted_values.data_type().clone()),
    );
    let out = GenericListArray::<O>::try_new(
        new_field,
        list.offsets().clone(),
        shifted_values,
        list.nulls().cloned(),
    )
    .map_err(|e| e.to_string())?;
    Ok(Arc::new(out))
}

fn shift_array_timestamps(
    array: &ArrayRef,
    spark_tz: &SparkTimeZone,
    utc_to_local: bool,
) -> Result<ArrayRef, String> {
    if !has_timestamp_kind(array.data_type(), utc_to_local) {
        return Ok(Arc::clone(array));
    }
    match array.data_type() {
        DataType::Timestamp(unit, tz_opt) if tz_opt.is_some() == utc_to_local => {
            let preserve_tz = tz_opt.clone();
            match unit {
                TimeUnit::Second => {
                    let prim = array
                        .as_primitive_opt::<TimestampSecondType>()
                        .ok_or_else(|| "Failed to downcast TimestampSecondArray".to_string())?;
                    let shifted = if utc_to_local {
                        spark_tz.utc_to_local_ticks_array(prim, false)
                    } else {
                        spark_tz.local_to_utc_ticks_array(prim, false)
                    }
                    .map_err(|e| e.to_string())?;
                    Ok(Arc::new(shifted.with_timezone_opt(preserve_tz)))
                }
                TimeUnit::Millisecond => {
                    let prim = array
                        .as_primitive_opt::<TimestampMillisecondType>()
                        .ok_or_else(|| {
                            "Failed to downcast TimestampMillisecondArray".to_string()
                        })?;
                    let shifted = if utc_to_local {
                        spark_tz.utc_to_local_ticks_array(prim, false)
                    } else {
                        spark_tz.local_to_utc_ticks_array(prim, false)
                    }
                    .map_err(|e| e.to_string())?;
                    Ok(Arc::new(shifted.with_timezone_opt(preserve_tz)))
                }
                TimeUnit::Microsecond => {
                    let prim = array
                        .as_primitive_opt::<TimestampMicrosecondType>()
                        .ok_or_else(|| {
                            "Failed to downcast TimestampMicrosecondArray".to_string()
                        })?;
                    let shifted = if utc_to_local {
                        spark_tz.utc_to_local_ticks_array(prim, false)
                    } else {
                        spark_tz.local_to_utc_ticks_array(prim, false)
                    }
                    .map_err(|e| e.to_string())?;
                    Ok(Arc::new(shifted.with_timezone_opt(preserve_tz)))
                }
                TimeUnit::Nanosecond => {
                    let prim = array
                        .as_primitive_opt::<TimestampNanosecondType>()
                        .ok_or_else(|| "Failed to downcast TimestampNanosecondArray".to_string())?;
                    let shifted = if utc_to_local {
                        spark_tz.utc_to_local_ticks_array(prim, false)
                    } else {
                        spark_tz.local_to_utc_ticks_array(prim, false)
                    }
                    .map_err(|e| e.to_string())?;
                    Ok(Arc::new(shifted.with_timezone_opt(preserve_tz)))
                }
            }
        }
        DataType::List(f) => shift_list_timestamps::<i32>(array, f, spark_tz, utc_to_local),
        DataType::LargeList(f) => shift_list_timestamps::<i64>(array, f, spark_tz, utc_to_local),
        DataType::FixedSizeList(f, size) => {
            let fsl = array
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .ok_or_else(|| "Failed to downcast FixedSizeListArray".to_string())?;
            let elem_size = usize::try_from(*size).unwrap_or(0);
            let child_vals = if let Some(parent_nulls) = fsl.nulls()
                && parent_nulls.null_count() > 0
                && elem_size > 0
            {
                let expanded = parent_nulls.expand(elem_size);
                mask_child_nulls(fsl.values(), &expanded)?
            } else {
                Arc::clone(fsl.values())
            };
            let shifted_values = shift_array_timestamps(&child_vals, spark_tz, utc_to_local)?;
            let new_field = Arc::new(
                f.as_ref()
                    .clone()
                    .with_data_type(shifted_values.data_type().clone()),
            );
            let out = FixedSizeListArray::try_new_with_length(
                new_field,
                *size,
                shifted_values,
                fsl.nulls().cloned(),
                fsl.len(),
            )
            .map_err(|e| e.to_string())?;
            Ok(Arc::new(out))
        }
        DataType::Struct(fields) => {
            let s = array
                .as_struct_opt()
                .ok_or_else(|| "Failed to downcast StructArray".to_string())?;
            let mut new_fields = Vec::with_capacity(fields.len());
            let mut new_cols = Vec::with_capacity(fields.len());
            for (field, col) in fields.iter().zip(s.columns().iter()) {
                let masked = if let Some(parent_nulls) = s.nulls()
                    && parent_nulls.null_count() > 0
                {
                    mask_child_nulls(col, parent_nulls)?
                } else {
                    Arc::clone(col)
                };
                let shifted = shift_array_timestamps(&masked, spark_tz, utc_to_local)?;
                new_fields.push(Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(shifted.data_type().clone()),
                ));
                new_cols.push(shifted);
            }
            let out = StructArray::try_new(new_fields.into(), new_cols, s.nulls().cloned())
                .map_err(|e| e.to_string())?;
            Ok(Arc::new(out))
        }
        DataType::Map(entries_field, sorted) => {
            let m = array
                .as_map_opt()
                .ok_or_else(|| "Failed to downcast MapArray".to_string())?;
            let entries_arr: ArrayRef = Arc::new(m.entries().clone());
            let shifted_entries = shift_array_timestamps(&entries_arr, spark_tz, utc_to_local)?;
            let struct_entries = shifted_entries
                .as_struct_opt()
                .ok_or_else(|| "Shifted MapArray entries must be StructArray".to_string())?
                .clone();
            let new_entries_field = Arc::new(
                entries_field
                    .as_ref()
                    .clone()
                    .with_data_type(shifted_entries.data_type().clone()),
            );
            let out = MapArray::try_new(
                new_entries_field,
                m.offsets().clone(),
                struct_entries,
                m.nulls().cloned(),
                *sorted,
            )
            .map_err(|e| e.to_string())?;
            Ok(Arc::new(out))
        }
        DataType::Dictionary(_, _) => downcast_dictionary_array! {
            array => {
                let shifted_vals = shift_array_timestamps(array.values(), spark_tz, utc_to_local)?;
                let out = DictionaryArray::try_new(array.keys().clone(), shifted_vals)
                    .map_err(|e| e.to_string())?;
                Ok(Arc::new(out))
            }
            other => Err(format!("Unsupported dictionary array type: {other}")),
        },
        _ => Ok(Arc::clone(array)),
    }
}

#[pyfunction]
fn utc_to_local_array<'py>(
    py: Python<'py>,
    array: &Bound<'py, PyAny>,
    timezone: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let spark_tz =
        SparkTimeZone::parse(timezone).map_err(|e| PyValueError::new_err(e.to_string()))?;
    let data = ArrayData::from_pyarrow_bound(array)?;
    let arr = make_array(data);
    let shifted = shift_array_timestamps(&arr, &spark_tz, true).map_err(PyRuntimeError::new_err)?;
    shifted.into_data().to_pyarrow(py)
}

#[pyfunction]
fn local_to_utc_array<'py>(
    py: Python<'py>,
    array: &Bound<'py, PyAny>,
    timezone: &str,
) -> PyResult<Bound<'py, PyAny>> {
    let spark_tz =
        SparkTimeZone::parse(timezone).map_err(|e| PyValueError::new_err(e.to_string()))?;
    let data = ArrayData::from_pyarrow_bound(array)?;
    let arr = make_array(data);
    let shifted =
        shift_array_timestamps(&arr, &spark_tz, false).map_err(PyRuntimeError::new_err)?;
    shifted.into_data().to_pyarrow(py)
}

pub struct PySpark;

impl PySpark {
    fn module(py: Python) -> PyResult<Bound<PyModule>> {
        static MODULE: PyOnceLock<Py<PyModule>> = PyOnceLock::new();

        Ok(MODULE
            .get_or_try_init(py, || -> PyResult<_> {
                let module = PyModule::from_code(
                    py,
                    CString::new(MODULE_SOURCE_CODE)?.as_c_str(),
                    CString::new(MODULE_FILE_NAME)?.as_c_str(),
                    CString::new(MODULE_NAME)?.as_c_str(),
                )?;
                module.add_function(wrap_pyfunction!(utc_to_local_array, &module)?)?;
                module.add_function(wrap_pyfunction!(local_to_utc_array, &module)?)?;
                Ok(module.unbind())
            })?
            .clone_ref(py)
            .into_bound(py))
    }

    pub fn pickle_serializer<'py>(
        py: Python<'py>,
        eval_type: i32,
        config: &PySparkUdfConfig,
        udtf_return_type: Option<&DataType>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let wire_opts = config.wire_options();
        let py_udtf_return_type = match udtf_return_type {
            Some(dt) => Some(dt.try_to_py(py, &wire_opts)?),
            None => None,
        };
        Self::module(py)?
            .getattr(intern!(py, "_create_pickle_serializer"))?
            .call1((eval_type, config.clone(), py_udtf_return_type))
    }

    pub fn batch_udf<'py>(
        py: Python<'py>,
        udf: Bound<'py, PyAny>,
        input_types: &[DataType],
        output_type: &DataType,
        config: &PySparkUdfConfig,
    ) -> PyResult<Bound<'py, PyAny>> {
        let wire_opts = config.wire_options();
        py_init_object(
            Self::module(py)?,
            intern!(py, "PySparkBatchUdf"),
            (
                udf,
                input_types.try_to_py(py, &wire_opts)?,
                output_type.try_to_py(py, &wire_opts)?,
                config.clone(),
            ),
        )
    }

    pub fn arrow_batch_udf<'py>(
        py: Python<'py>,
        udf: Bound<'py, PyAny>,
        config: &PySparkUdfConfig,
    ) -> PyResult<Bound<'py, PyAny>> {
        py_init_object(
            Self::module(py)?,
            intern!(py, "PySparkArrowBatchUdf"),
            (udf, config.clone()),
        )
    }

    pub fn scalar_pandas_udf<'py>(
        py: Python<'py>,
        udf: Bound<'py, PyAny>,
        config: &PySparkUdfConfig,
    ) -> PyResult<Bound<'py, PyAny>> {
        py_init_object(
            Self::module(py)?,
            intern!(py, "PySparkScalarPandasUdf"),
            (udf, config.clone()),
        )
    }

    pub fn scalar_pandas_iter_udf<'py>(
        py: Python<'py>,
        udf: Bound<'py, PyAny>,
        passthrough_columns: usize,
        output_name: &str,
        config: &PySparkUdfConfig,
        buffer: PyPassthroughBuffer,
    ) -> PyResult<Bound<'py, PyAny>> {
        py_init_object(
            Self::module(py)?,
            intern!(py, "PySparkScalarPandasIterUdf"),
            (
                udf,
                passthrough_columns,
                output_name,
                config.clone(),
                buffer,
            ),
        )
    }

    // Arrow-native scalar UDF: user function receives pyarrow.Array directly
    pub fn scalar_arrow_udf<'py>(
        py: Python<'py>,
        udf: Bound<'py, PyAny>,
        config: &PySparkUdfConfig,
    ) -> PyResult<Bound<'py, PyAny>> {
        py_init_object(
            Self::module(py)?,
            intern!(py, "PySparkScalarArrowUdf"),
            (udf, config.clone()),
        )
    }

    // Arrow-native scalar iterator UDF: user function is Iterator[pa.Array] → Iterator[pa.Array]
    pub fn scalar_arrow_iter_udf<'py>(
        py: Python<'py>,
        udf: Bound<'py, PyAny>,
        config: &PySparkUdfConfig,
    ) -> PyResult<Bound<'py, PyAny>> {
        py_init_object(
            Self::module(py)?,
            intern!(py, "PySparkScalarArrowIterUdf"),
            (udf, config.clone()),
        )
    }

    pub fn group_agg_udf<'py>(
        py: Python<'py>,
        udf: Bound<'py, PyAny>,
        input_names: Vec<String>,
        config: &PySparkUdfConfig,
    ) -> PyResult<Bound<'py, PyAny>> {
        py_init_object(
            Self::module(py)?,
            intern!(py, "PySparkGroupAggUdf"),
            (udf, input_names, config.clone()),
        )
    }

    // Arrow-native grouped aggregate UDF: user receives pa.Arrays, returns scalar
    pub fn group_agg_arrow_udf<'py>(
        py: Python<'py>,
        udf: Bound<'py, PyAny>,
        config: &PySparkUdfConfig,
    ) -> PyResult<Bound<'py, PyAny>> {
        py_init_object(
            Self::module(py)?,
            intern!(py, "PySparkGroupAggArrowUdf"),
            (udf, config.clone()),
        )
    }

    pub fn group_map_udf<'py>(
        py: Python<'py>,
        udf: Bound<'py, PyAny>,
        input_names: Vec<String>,
        is_pandas: bool,
        is_iter: bool,
        config: &PySparkUdfConfig,
    ) -> PyResult<Bound<'py, PyAny>> {
        py_init_object(
            Self::module(py)?,
            intern!(py, "PySparkGroupMapUdf"),
            (udf, input_names, is_pandas, is_iter, config.clone()),
        )
    }

    pub fn cogroup_map_udf<'py>(
        py: Python<'py>,
        udf: Bound<'py, PyAny>,
        left_names: Vec<String>,
        right_names: Vec<String>,
        is_pandas: bool,
        config: &PySparkUdfConfig,
    ) -> PyResult<Bound<'py, PyAny>> {
        py_init_object(
            Self::module(py)?,
            intern!(py, "PySparkCoGroupMapUdf"),
            (udf, left_names, right_names, is_pandas, config.clone()),
        )
    }

    pub fn map_pandas_iter_udf<'py>(
        py: Python<'py>,
        udf: Bound<'py, PyAny>,
        config: &PySparkUdfConfig,
    ) -> PyResult<Bound<'py, PyAny>> {
        py_init_object(
            Self::module(py)?,
            intern!(py, "PySparkMapPandasIterUdf"),
            (udf, config.clone()),
        )
    }

    pub fn map_arrow_iter_udf<'py>(
        py: Python<'py>,
        udf: Bound<'py, PyAny>,
        _config: &PySparkUdfConfig,
    ) -> PyResult<Bound<'py, PyAny>> {
        py_init_object(
            Self::module(py)?,
            intern!(py, "PySparkMapArrowIterUdf"),
            (udf,),
        )
    }

    pub fn table_udf<'py>(
        py: Python<'py>,
        udf: Bound<'py, PyAny>,
        input_types: &[DataType],
        passthrough_columns: usize,
        output_schema: &SchemaRef,
        config: &PySparkUdfConfig,
    ) -> PyResult<Bound<'py, PyAny>> {
        let wire_opts = config.wire_options();
        py_init_object(
            Self::module(py)?,
            intern!(py, "PySparkTableUdf"),
            (
                udf,
                input_types.try_to_py(py, &wire_opts)?,
                passthrough_columns,
                output_schema.try_to_py(py, &wire_opts)?,
                config.clone(),
            ),
        )
    }

    pub fn arrow_table_udf<'py>(
        py: Python<'py>,
        udf: Bound<'py, PyAny>,
        input_names: &[String],
        input_types: &[DataType],
        passthrough_columns: usize,
        output_schema: &SchemaRef,
        config: &PySparkUdfConfig,
    ) -> PyResult<Bound<'py, PyAny>> {
        let wire_opts = config.wire_options();
        py_init_object(
            Self::module(py)?,
            intern!(py, "PySparkArrowTableUdf"),
            (
                udf,
                input_names.to_vec(),
                input_types.try_to_py(py, &wire_opts)?,
                passthrough_columns,
                output_schema.try_to_py(py, &wire_opts)?,
                config.clone(),
            ),
        )
    }

    pub fn analyze_udtf<'py>(
        py: Python<'py>,
        handler: Bound<'py, PyAny>,
        arguments: Bound<'py, PyAny>,
        config: &PySparkUdfConfig,
    ) -> PyResult<Bound<'py, PyAny>> {
        Self::module(py)?
            .getattr(intern!(py, "analyze_udtf"))?
            .call1((handler, arguments, config.clone()))
    }
}
