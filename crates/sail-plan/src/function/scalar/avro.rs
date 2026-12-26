// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::array::{Array, AsArray, MapArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::DataType;
use datafusion_common::ScalarValue;
use datafusion_expr::{Expr, ScalarUDF};
use sail_common_datafusion::literal::LiteralEvaluator;
use sail_function::scalar::avro::{FromAvro, FromAvroOptions};

use crate::error::{PlanError, PlanResult};
use crate::function::common::{ScalarFunction, ScalarFunctionBuilder as F, ScalarFunctionInput};

fn from_avro(
    ScalarFunctionInput {
        arguments,
        function_context,
    }: ScalarFunctionInput,
) -> PlanResult<Expr> {
    let (data, schema, options) = match arguments.as_slice() {
        [data, schema] => (data, schema, None),
        [data, schema, options] => (data, schema, Some(options)),
        _ => {
            return Err(PlanError::invalid(
                "from_avro expects 2 or 3 arguments: binary data, schema JSON string, and optional options map",
            ));
        }
    };
    let writer_schema = evaluate_schema_argument(schema)?;
    let options = match options {
        Some(expr) => evaluate_options_argument(expr)?,
        None => FromAvroOptions::default(),
    };

    let session_timezone = function_context.plan_config.session_timezone.clone();
    let udf = FromAvro::try_new(session_timezone, writer_schema, options)?;
    Ok(ScalarUDF::from(udf).call(vec![data.clone()]))
}

/// Rejects volatile expressions, since each planning request could see a different value.
fn evaluate_constant_argument(expr: &Expr, message: &str) -> PlanResult<ScalarValue> {
    if expr.is_volatile() {
        return Err(PlanError::invalid(message));
    }
    LiteralEvaluator::new()
        .evaluate(expr)
        .map_err(|_| PlanError::invalid(message))
}

fn evaluate_schema_argument(expr: &Expr) -> PlanResult<String> {
    let scalar = evaluate_constant_argument(
        expr,
        "the second argument of from_avro must be a constant string containing the Avro schema JSON",
    )?;
    match scalar.try_as_str() {
        Some(Some(schema)) => Ok(schema.to_string()),
        _ if scalar.is_null() => Err(PlanError::invalid(
            "the Avro schema argument of from_avro must not be null",
        )),
        _ => Err(PlanError::invalid(format!(
            "the second argument of from_avro must be a constant string, got {}",
            scalar.data_type()
        ))),
    }
}

fn evaluate_options_argument(expr: &Expr) -> PlanResult<FromAvroOptions> {
    let scalar = evaluate_constant_argument(
        expr,
        "the third argument of from_avro must be a constant map of strings to strings",
    )?;
    match scalar {
        ScalarValue::Null => Ok(FromAvroOptions::default()),
        ScalarValue::Map(map_array) => extract_options_from_map(map_array.as_ref()),
        other => Err(PlanError::invalid(format!(
            "the third argument of from_avro must be a constant map of strings to strings, got {}",
            other.data_type()
        ))),
    }
}

fn extract_options_from_map(map_array: &MapArray) -> PlanResult<FromAvroOptions> {
    let entries = map_array.entries();
    let key_type = entries.column(0).data_type();
    let value_type = entries.column(1).data_type();

    let valid_types = [key_type, value_type]
        .iter()
        .all(|data_type| data_type.is_string() || data_type.is_null());
    if !valid_types {
        return Err(PlanError::invalid(format!(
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
            PlanError::invalid("from_avro options map must not contain null keys")
        })?;
        let value = value.ok_or_else(|| {
            PlanError::invalid("from_avro options map must not contain null values")
        })?;
        pairs.push((key.to_owned(), value.to_owned()));
    }

    Ok(FromAvroOptions::from_pairs(pairs)?)
}

pub(super) fn list_built_in_avro_functions() -> Vec<(&'static str, ScalarFunction)> {
    vec![("from_avro", F::custom(from_avro))]
}
