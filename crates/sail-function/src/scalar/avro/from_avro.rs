// SPDX-License-Identifier: Apache-2.0

use std::io::Cursor;
use std::sync::Arc;

use apache_avro::reader::datum::GenericDatumReader;
use apache_avro::schema::ResolvedSchema;
use apache_avro::types::Value;
use datafusion::arrow::array::{Array, ArrayRef, AsArray};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion_common::{DataFusionError, Result, ScalarValue, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};

use super::constant_string;
use super::decode::{build_array, null_record};
use super::schema::{AvroContext, map_type, parse_schema};

/// `from_avro(binary, jsonFormatSchema[, options])`: decodes Avro binary data to a Spark value.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FromAvro {
    session_timezone: Arc<str>,
    signature: Signature,
}

impl FromAvro {
    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    FailFast,
    Permissive,
}

/// The `mode` option. Spark defaults to `FAILFAST` and treats an unknown mode as `PERMISSIVE`.
fn parse_mode(options: Option<&ArrayRef>) -> Result<Mode> {
    let Some(map) = options.and_then(|o| o.as_map_opt()) else {
        return Ok(Mode::FailFast);
    };
    let entries = map.entries();
    let keys = cast(entries.column(0), &DataType::Utf8)?;
    let values = cast(entries.column(1), &DataType::Utf8)?;
    let (keys, values) = (keys.as_string::<i32>(), values.as_string::<i32>());
    for i in 0..keys.len() {
        if keys.value(i).eq_ignore_ascii_case("mode") && !values.is_null(i) {
            return match values.value(i).to_ascii_uppercase().as_str() {
                "FAILFAST" => Ok(Mode::FailFast),
                "DROPMALFORMED" => plan_err!(
                    "[PARSE_MODE_UNSUPPORTED] The function `from_avro` doesn't support the \
                     DROPMALFORMED mode. Acceptable modes are PERMISSIVE and FAILFAST."
                ),
                _ => Ok(Mode::Permissive),
            };
        }
    }
    Ok(Mode::FailFast)
}

fn schema_json(value: Option<&ScalarValue>) -> Result<String> {
    match value.and_then(constant_string) {
        Some(Some(json)) => Ok(json),
        Some(None) => exec_err!("Cannot parse <null> schema"),
        None => plan_err!(
            "[DATATYPE_MISMATCH.TYPE_CHECK_FAILURE_WITH_HINT] The second argument of the \
             FROM_AVRO SQL function must be a constant string containing the JSON representation \
             of the schema to use for converting the value from Avro format."
        ),
    }
}

impl ScalarUDFImpl for FromAvro {
    fn name(&self) -> &str {
        "from_avro"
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
        if !(2..=3).contains(&args.arg_fields.len()) {
            return plan_err!(
                "[WRONG_NUM_ARGS] `from_avro` requires [2, 3] parameters but the actual number \
                 is {}",
                args.arg_fields.len()
            );
        }
        if !matches!(
            args.arg_fields[0].data_type(),
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::Null
        ) {
            return plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The first parameter of `from_avro` \
                 requires the \"BINARY\" type, however the argument has the type \"{}\".",
                args.arg_fields[0].data_type()
            );
        }
        let json = schema_json(args.scalar_arguments.get(1).copied().flatten())?;
        let schema = parse_schema(self.name(), &json)?;
        let resolved = ResolvedSchema::try_from(&schema)
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;
        let ctx = AvroContext::new(&resolved, Some(self.session_timezone.clone()), true);
        let (data_type, _) = map_type(&schema, &ctx)?;
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let input = args.args[0].to_array(rows)?;
        let input = cast(&input, &DataType::Binary)?;
        let input = input.as_binary::<i32>();
        let Some(ColumnarValue::Scalar(schema_value)) = args.args.get(1) else {
            return exec_err!("from_avro requires the schema to be a constant");
        };
        let json = schema_json(Some(schema_value))?;
        let options = match args.args.get(2) {
            Some(value) => Some(value.to_array(1)?),
            None => None,
        };
        let mode = parse_mode(options.as_ref())?;
        let schema = parse_schema(self.name(), &json)?;
        let resolved = ResolvedSchema::try_from(&schema)
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;
        let ctx = AvroContext::new(&resolved, Some(self.session_timezone.clone()), true);
        let reader = GenericDatumReader::builder(&schema)
            .build()
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;

        let mut decoded: Vec<Option<Value>> = Vec::with_capacity(input.len());
        for i in 0..input.len() {
            if input.is_null(i) {
                decoded.push(None);
                continue;
            }
            // Bytes after the first datum are ignored, as in Spark.
            match reader.read_value(&mut Cursor::new(input.value(i))) {
                Ok(value) => decoded.push(Some(value)),
                Err(e) => match mode {
                    Mode::FailFast => {
                        return exec_err!(
                            "[MALFORMED_RECORD_IN_PARSING] Malformed records are detected in \
                             record parsing. Current parse Mode: FAILFAST. To process malformed \
                             records as null result, try setting the option 'mode' as \
                             'PERMISSIVE'. ({e})"
                        );
                    }
                    Mode::Permissive => decoded.push(null_record(&schema, &ctx)?),
                },
            }
        }
        let rows: Vec<Option<&Value>> = decoded.iter().map(Option::as_ref).collect();
        let array = build_array(&schema, &ctx, &rows)?;
        if matches!(args.args[0], ColumnarValue::Scalar(_)) && array.len() == 1 {
            return Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?));
        }
        Ok(ColumnarValue::Array(array))
    }
}
