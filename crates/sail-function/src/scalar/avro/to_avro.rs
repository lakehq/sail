// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use apache_avro::schema::ResolvedSchema;
use apache_avro::writer::datum::GenericDatumWriter;
use datafusion::arrow::array::{Array, BinaryArray};
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion_common::{DataFusionError, Result, ScalarValue, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use super::constant_string;
use super::encode::{derive_schema, write_value};
use super::schema::{AvroContext, parse_schema};

/// `to_avro(value[, jsonFormatSchema])`: the Avro binary encoding of a value.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ToAvro {
    signature: Signature,
}

impl Default for ToAvro {
    fn default() -> Self {
        Self::new()
    }
}

impl ToAvro {
    pub fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ToAvro {
    fn name(&self) -> &str {
        "to_avro"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<Arc<Field>> {
        if !(1..=2).contains(&args.arg_fields.len()) {
            return plan_err!(
                "[WRONG_NUM_ARGS] `to_avro` requires [1, 2] parameters but the actual number is {}",
                args.arg_fields.len()
            );
        }
        if let Some(arg) = args.arg_fields.get(1) {
            let constant = args
                .scalar_arguments
                .get(1)
                .copied()
                .flatten()
                .is_some_and(|v| constant_string(v).is_some());
            if !constant {
                let _ = arg;
                return plan_err!(
                    "[DATATYPE_MISMATCH.TYPE_CHECK_FAILURE_WITH_HINT] The second argument of the \
                     TO_AVRO SQL function must be a constant string containing the JSON \
                     representation of the schema to use for converting the value to Avro format."
                );
            }
        }
        let nullable = args.arg_fields[0].is_nullable();
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Binary,
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let array = args.args[0].to_array(rows)?;
        let field = &args.arg_fields[0];
        let schema = match args.args.get(1) {
            Some(ColumnarValue::Scalar(value)) => match constant_string(value) {
                Some(Some(json)) => parse_schema(self.name(), &json)?,
                // Spark treats a NULL schema as no schema.
                _ => derived_schema(field.data_type(), field.is_nullable())?,
            },
            Some(ColumnarValue::Array(_)) => {
                return exec_err!("to_avro requires the schema to be a constant");
            }
            None => derived_schema(field.data_type(), field.is_nullable())?,
        };
        let resolved = ResolvedSchema::try_from(&schema)
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;
        let ctx = AvroContext::new(&resolved, None, false);
        let writer = GenericDatumWriter::builder(&schema)
            .build()
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;
        let mut out: Vec<Option<Vec<u8>>> = Vec::with_capacity(array.len());
        for row in 0..array.len() {
            if array.is_null(row) {
                out.push(None);
                continue;
            }
            let value = write_value(&array, row, &schema, &ctx)?;
            let bytes = writer
                .write_value_to_vec(value)
                .map_err(|e| DataFusionError::Execution(format!("cannot write Avro data: {e}")))?;
            out.push(Some(bytes));
        }
        if matches!(args.args[0], ColumnarValue::Scalar(_)) && out.len() == 1 {
            return Ok(ColumnarValue::Scalar(ScalarValue::Binary(out.remove(0))));
        }
        Ok(ColumnarValue::Array(Arc::new(BinaryArray::from_iter(out))))
    }
}

fn derived_schema(data_type: &DataType, nullable: bool) -> Result<apache_avro::Schema> {
    let json = derive_schema(data_type, nullable, "topLevelRecord", "")?;
    parse_schema("to_avro", &json.to_string())
}
