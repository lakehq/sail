// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use apache_avro::schema::ResolvedSchema;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use super::constant_string;
use super::schema::{AvroContext, ddl, map_type, parse_schema};

/// `schema_of_avro(jsonFormatSchema[, options])`: the Spark DDL of an Avro schema.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SchemaOfAvro {
    signature: Signature,
}

impl Default for SchemaOfAvro {
    fn default() -> Self {
        Self::new()
    }
}

impl SchemaOfAvro {
    pub fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SchemaOfAvro {
    fn name(&self) -> &str {
        "schema_of_avro"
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
                "[WRONG_NUM_ARGS] `schema_of_avro` requires [1, 2] parameters but the actual \
                 number is {}",
                args.arg_fields.len()
            );
        }
        match args.scalar_arguments.first().copied().flatten() {
            Some(value) if constant_string(value).is_some() => {}
            _ => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.TYPE_CHECK_FAILURE_WITH_HINT] The first argument of the \
                     SCHEMA_OF_AVRO SQL function must be a constant string containing the JSON \
                     representation of the schema."
                );
            }
        }
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, false)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let Some(ColumnarValue::Scalar(value)) = args.args.first() else {
            return exec_err!("schema_of_avro requires a constant schema");
        };
        let Some(Some(json)) = constant_string(value) else {
            return exec_err!("Cannot parse <null> schema");
        };
        let schema = parse_schema(self.name(), &json)?;
        let resolved = ResolvedSchema::try_from(&schema)
            .map_err(|e| datafusion_common::DataFusionError::Execution(e.to_string()))?;
        let ctx = AvroContext::new(&resolved, Some(Arc::from("UTC")), false);
        let (data_type, _) = map_type(&schema, &ctx)?;
        Ok(ColumnarValue::Scalar(ScalarValue::Utf8(Some(ddl(
            &data_type,
        )))))
    }
}
