// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow_schema::Schema;
use datafusion::arrow::array::{Array, AsArray, MapArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion::physical_expr::PhysicalExpr;
use datafusion_common::ScalarValue;
use datafusion_expr::{ColumnarValue, ScalarUDF};
use sail_function::scalar::avro::{FromAvro, FromAvroOptions};

use crate::builtin::common::{ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput};
use crate::error::{PlanFunctionError, PlanFunctionResult};
use crate::kernel::{BoundExpr, call_udf};

fn from_avro(
    ScalarFunctionInput {
        arguments,
        function_context,
    }: ScalarFunctionInput,
) -> PlanFunctionResult<BoundExpr> {
    let (data, schema, options) = match arguments.as_slice() {
        [data, schema] => (data, schema, None),
        [data, schema, options] => (data, schema, Some(options)),
        _ => {
            return Err(PlanFunctionError::invalid(
                "from_avro expects 2 or 3 arguments: binary data, schema JSON string, and optional options map",
            ));
        }
    };
    let writer_schema = evaluate_schema_argument(schema)?;
    let options = match options {
        Some(expr) => evaluate_options_argument(expr)?,
        None => FromAvroOptions::default(),
    };

    let session_timezone = function_context.plan_config.session_timezone_label();
    let udf = FromAvro::try_new(session_timezone, writer_schema, options)?;
    Ok(call_udf(ScalarUDF::from(udf), vec![data.clone()]))
}

/// Rejects volatile expressions, since each planning request could see a different value.
fn evaluate_constant_argument(expr: &BoundExpr, message: &str) -> PlanFunctionResult<ScalarValue> {
    if expr.is_volatile() {
        return Err(PlanFunctionError::invalid(message));
    }
    let val = expr.value_ref()?;
    if let Some(scalar) = &val.constant {
        return Ok(scalar.clone());
    }
    evaluate_physical_constant(&val.expression, message)
}

fn evaluate_physical_constant(
    expr: &Arc<dyn PhysicalExpr>,
    message: &str,
) -> PlanFunctionResult<ScalarValue> {
    let empty_schema = Arc::new(Schema::empty());
    let batch = RecordBatch::try_new_with_options(
        empty_schema,
        Vec::new(),
        &RecordBatchOptions::new().with_row_count(Some(1)),
    )
    .map_err(|_| PlanFunctionError::invalid(message))?;
    match expr
        .evaluate(&batch)
        .map_err(|_| PlanFunctionError::invalid(message))?
    {
        ColumnarValue::Scalar(s) => Ok(s),
        ColumnarValue::Array(arr) if !arr.is_empty() => {
            ScalarValue::try_from_array(&arr, 0).map_err(|_| PlanFunctionError::invalid(message))
        }
        _ => Err(PlanFunctionError::invalid(message)),
    }
}

fn evaluate_schema_argument(expr: &BoundExpr) -> PlanFunctionResult<String> {
    let scalar = evaluate_constant_argument(
        expr,
        "the second argument of from_avro must be a constant string containing the Avro schema JSON",
    )?;
    match scalar.try_as_str() {
        Some(Some(schema)) => Ok(schema.to_string()),
        _ if scalar.is_null() => Err(PlanFunctionError::invalid(
            "the Avro schema argument of from_avro must not be null",
        )),
        _ => Err(PlanFunctionError::invalid(format!(
            "the second argument of from_avro must be a constant string, got {}",
            scalar.data_type()
        ))),
    }
}

fn evaluate_options_argument(expr: &BoundExpr) -> PlanFunctionResult<FromAvroOptions> {
    let scalar = evaluate_constant_argument(
        expr,
        "the third argument of from_avro must be a constant map of strings to strings",
    )?;
    match scalar {
        ScalarValue::Null => Ok(FromAvroOptions::default()),
        ScalarValue::Map(map_array) => extract_options_from_map(map_array.as_ref()),
        other => Err(PlanFunctionError::invalid(format!(
            "the third argument of from_avro must be a constant map of strings to strings, got {}",
            other.data_type()
        ))),
    }
}

fn extract_options_from_map(map_array: &MapArray) -> PlanFunctionResult<FromAvroOptions> {
    let entries = map_array.entries();
    let key_type = entries.column(0).data_type();
    let value_type = entries.column(1).data_type();

    let valid_types = [key_type, value_type]
        .iter()
        .all(|data_type| data_type.is_string() || data_type.is_null());
    if !valid_types {
        return Err(PlanFunctionError::invalid(format!(
            "the third argument of from_avro must be a constant map of strings to strings, got Map<{key_type}, {value_type}>"
        )));
    }

    if map_array.is_null(0) {
        return Ok(FromAvroOptions::default());
    }

    let row_entries = map_array.value(0);
    let keys = cast(row_entries.column(0), &DataType::Utf8)?;
    let values = cast(row_entries.column(1), &DataType::Utf8)?;
    let mut pairs = Vec::with_capacity(row_entries.len());
    for (key, value) in keys
        .as_string::<i32>()
        .iter()
        .zip(values.as_string::<i32>().iter())
    {
        let key = key.ok_or_else(|| {
            PlanFunctionError::invalid("from_avro options map must not contain null keys")
        })?;
        let value = value.ok_or_else(|| {
            PlanFunctionError::invalid("from_avro options map must not contain null values")
        })?;
        pairs.push((key.to_owned(), value.to_owned()));
    }

    Ok(FromAvroOptions::from_pairs(pairs)?)
}

pub(super) fn list_built_in_avro_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![("from_avro", F::custom(from_avro))]
}
