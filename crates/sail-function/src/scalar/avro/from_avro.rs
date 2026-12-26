// SPDX-License-Identifier: Apache-2.0

use std::fmt::Display;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, new_empty_array, new_null_array,
};
use datafusion::arrow::compute::{CastOptions, cast_with_options, filter, interleave};
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, DecimalType, Field, FieldRef, TimeUnit, TimestampMillisecondType,
};
use datafusion_common::{
    Result, ScalarValue, exec_err, internal_datafusion_err, internal_err, plan_err,
};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common_datafusion::array::placeholder::placeholder_array;

mod decode;

use self::decode::{RowOutcome, decode_rows};
use super::options::{AvroParseMode, FromAvroOptions};
use super::schema::PreparedAvroSchema;

/// Spark's `from_avro`: one unframed datum per row, with schema fixed at planning time.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FromAvro {
    session_timezone: Arc<str>,
    writer_schema: String,
    options: FromAvroOptions,
    prepared: PreparedAvroSchema,
    signature: Signature,
}

impl FromAvro {
    pub const NAME: &'static str = "from_avro";

    pub fn try_new(
        session_timezone: Arc<str>,
        writer_schema: String,
        options: FromAvroOptions,
    ) -> Result<Self> {
        let prepared = PreparedAvroSchema::prepare(&writer_schema, &options, &session_timezone)?;
        Ok(Self {
            session_timezone,
            writer_schema,
            options,
            prepared,
            signature: Signature::user_defined(Volatility::Immutable),
        })
    }

    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }
    pub fn writer_schema(&self) -> &str {
        &self.writer_schema
    }
    pub fn options(&self) -> FromAvroOptions {
        self.options
    }

    fn decode_batch(&self, input: &BinaryArray) -> Result<ArrayRef> {
        let (decoded, mut outcomes) = decode_rows(self, input)?;
        let cast_options = CastOptions {
            safe: false,
            ..CastOptions::default()
        };
        let converted = match decoded {
            Some(decoded) => {
                let validated = self.validate_decoded_rows(decoded, &mut outcomes)?;
                Some(cast_with_options(
                    &validated,
                    &self.prepared.output_type,
                    &cast_options,
                )?)
            }
            None => None,
        };
        assemble_output(converted.as_ref(), &outcomes, &self.prepared.output_type)
    }

    /// Validate before casting: Arrow can null only an overflowing timestamp field,
    /// while Spark rejects the entire record. PERMISSIVE must return a struct with
    /// every field null; FAILFAST must return an error. Decimal precision failures
    /// follow the same rule, even when Arrow's cast would retain the value.
    fn validate_decoded_rows(
        &self,
        decoded: ArrayRef,
        outcomes: &mut [RowOutcome],
    ) -> Result<ArrayRef> {
        let Err(error) = validate_slice(decoded.as_ref()) else {
            return Ok(decoded);
        };
        self.malformed_record(error)?;

        let valid_rows: Vec<bool> = (0..decoded.len())
            .map(|row| validate_slice(decoded.slice(row, 1).as_ref()).is_ok())
            .collect();
        for (outcome, valid) in outcomes
            .iter_mut()
            .filter(|outcome| matches!(outcome, RowOutcome::Decoded))
            .zip(&valid_rows)
        {
            if !valid {
                *outcome = RowOutcome::Malformed;
            }
        }
        Ok(filter(decoded.as_ref(), &BooleanArray::from(valid_rows))?)
    }

    fn malformed_record(&self, error: impl Display) -> Result<()> {
        if self.options.mode == AvroParseMode::FailFast {
            return exec_err!(
                "Malformed records are detected in record parsing. Current parse Mode: FAILFAST. To process malformed records as null result, try setting the option 'mode' as 'PERMISSIVE'. Cause: {error}"
            );
        }
        Ok(())
    }
}

impl ScalarUDFImpl for FromAvro {
    fn name(&self) -> &str {
        Self::NAME
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }
    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(
            self.name(),
            self.prepared.output_type.clone(),
            true,
        )))
    }
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [
                DataType::Binary
                | DataType::LargeBinary
                | DataType::BinaryView
                | DataType::FixedSizeBinary(_)
                | DataType::Null,
            ] => Ok(vec![DataType::Binary]),
            [other] => plan_err!(
                "`{}` expects a binary column as its first argument, got {other}",
                Self::NAME
            ),
            _ => plan_err!(
                "`{}` expects 1 binary argument, got {}",
                Self::NAME,
                arg_types.len()
            ),
        }
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [input] = args.args.as_slice() else {
            return exec_err!(
                "`{}` expects 1 binary argument, got {}",
                Self::NAME,
                args.args.len()
            );
        };
        let scalar = matches!(input, ColumnarValue::Scalar(_));
        let input = input.to_array(if scalar { 1 } else { args.number_rows })?;
        let binary = input
            .as_binary_opt::<i32>()
            .ok_or_else(|| internal_datafusion_err!("from_avro input was not coerced to Binary"))?;
        let output = self.decode_batch(binary)?;
        if scalar {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                output.as_ref(),
                0,
            )?))
        } else {
            Ok(ColumnarValue::Array(output))
        }
    }
}

fn validate_slice(array: &dyn Array) -> Result<()> {
    if array.is_empty() {
        return Ok(());
    }
    match array.data_type() {
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            for millis in array
                .as_primitive::<TimestampMillisecondType>()
                .iter()
                .flatten()
            {
                if millis.checked_mul(1_000).is_none() {
                    return exec_err!("timestamp-millis overflow: {millis}");
                }
            }
        }
        DataType::Decimal128(precision, scale) => {
            for value in array.as_primitive::<Decimal128Type>().iter().flatten() {
                Decimal128Type::validate_decimal_precision(value, *precision, *scale)?;
            }
        }
        DataType::Struct(_) => {
            for column in array.as_struct().columns() {
                validate_slice(column.as_ref())?;
            }
        }
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let offsets = list.value_offsets();
            let start = offsets[0] as usize;
            let end = offsets[list.len()] as usize;
            if start < end {
                validate_slice(list.values().slice(start, end - start).as_ref())?;
            }
        }
        DataType::Map(..) => {
            let map = array.as_map();
            let offsets = map.value_offsets();
            let start = offsets[0] as usize;
            let end = offsets[map.len()] as usize;
            if start < end {
                validate_slice(&map.entries().slice(start, end - start))?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Insert null inputs and malformed records without rebuilding the decoded arrays.
fn assemble_output(
    decoded: Option<&ArrayRef>,
    outcomes: &[RowOutcome],
    output_type: &DataType,
) -> Result<ArrayRef> {
    if let Some(decoded) = decoded
        && decoded.len() == outcomes.len()
    {
        return Ok(Arc::clone(decoded));
    }
    let empty = new_empty_array(output_type);
    let null = new_null_array(output_type, 1);
    // A malformed PERMISSIVE record is a present struct with nullable children.
    // A null input always yields a null parent, including in FAILFAST mode.
    let malformed = if matches!(output_type, DataType::Struct(_))
        && outcomes.contains(&RowOutcome::Malformed)
    {
        placeholder_array(output_type, 1)?
    } else {
        Arc::clone(&null)
    };
    let sources = [
        decoded.unwrap_or(&empty).as_ref(),
        null.as_ref(),
        malformed.as_ref(),
    ];
    let mut decoded_index = 0;
    let mut rows = Vec::with_capacity(outcomes.len());
    for outcome in outcomes {
        match outcome {
            RowOutcome::Decoded => {
                rows.push((0, decoded_index));
                decoded_index += 1;
            }
            RowOutcome::NullInput => rows.push((1, 0)),
            RowOutcome::Malformed => rows.push((2, 0)),
        }
    }
    Ok(interleave(&sources, &rows)?)
}
