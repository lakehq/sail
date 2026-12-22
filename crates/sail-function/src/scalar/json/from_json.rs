// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::*;
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::datatypes::*;
use datafusion::error::{DataFusionError, Result};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{ScalarValue, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;
use sail_common::datetime::calendar::{MILLIS_PER_DAY, NANOS_PER_SECOND, ticks_per_second};
use sail_common::spec;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_spark::data_type::JsonDataType;
use serde_json::Value;

use crate::scalar::datetime::utils::common::{
    StringArgAccessor, finish_timestamp_array, scalar_str_ref,
};
use crate::scalar::datetime::utils::structured::{
    NullEntryPolicy, PinnedTimeZone, StructuredOptionsMap, StructuredTemporalOptions,
    coerce_string_options_map, parse_structured_date32, parse_structured_time_nanos,
    parse_structured_timestamp, short_circuit_first_arg_empty_or_null,
};

/// UDF implementation of `from_json`, similar to Spark's `from_json`.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct FromJson {
    session_timezone: PinnedTimeZone,
    default_timestamp_ntz: bool,
    signature: Signature,
}

#[derive(Debug)]
struct FromJsonOptions {
    temporal: StructuredTemporalOptions,
}

impl FromJsonOptions {
    fn from_columnar(
        opts_arg: Option<&ColumnarValue>,
        session_timezone: &PinnedTimeZone,
        config: &ConfigOptions,
    ) -> Result<Self> {
        let temporal = match opts_arg {
            Some(col) => {
                let opts = StructuredOptionsMap::parse_columnar(
                    col,
                    NullEntryPolicy::IgnoreNullKeysAllowNullValues,
                    FromJson::FROM_JSON_NAME,
                )?;
                StructuredTemporalOptions::from_options_map(session_timezone, config, &opts, false)?
            }
            None => StructuredTemporalOptions::new(session_timezone, config)?,
        };
        Ok(Self { temporal })
    }
}

impl FromJson {
    pub const FROM_JSON_NAME: &'static str = "from_json";

    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone: PinnedTimeZone::new(session_timezone),
            default_timestamp_ntz: false,
            // Time-only timestamps resolve against the current date, so results are not constant.
            signature: Signature::user_defined(Volatility::Stable),
        }
    }

    pub fn with_timestamp_ntz(mut self, timestamp_ntz: bool) -> Self {
        self.default_timestamp_ntz = timestamp_ntz;
        self
    }

    pub fn session_timezone(&self) -> &str {
        self.session_timezone.as_str()
    }
}

impl ScalarUDFImpl for FromJson {
    fn name(&self) -> &str {
        Self::FROM_JSON_NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    /// Spark: `JsonToStructs.nullable = true`, unconditional.
    /// <https://github.com/apache/spark/blob/v4.2.0/sql/catalyst/src/main/scala/org/apache/spark/sql/catalyst/expressions/jsonExpressions.scala#L273>
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let ReturnFieldArgs {
            arg_fields,
            scalar_arguments,
        } = args;
        if !(2..=3).contains(&arg_fields.len()) {
            return plan_err!(
                "`{}` function requires 2 or 3 arguments, got {}",
                Self::FROM_JSON_NAME,
                arg_fields.len()
            );
        }
        let Some(schema_str) = scalar_arguments
            .get(1)
            .and_then(|opt| opt.as_ref())
            .and_then(|scalar| scalar_str_ref(scalar).ok().flatten())
        else {
            return plan_err!(
                "`{}` function requires the schema argument to be a string literal",
                Self::FROM_JSON_NAME
            );
        };

        let dt = resolve_json_schema(
            schema_str,
            self.session_timezone.as_str(),
            self.default_timestamp_ntz,
        )?;
        Ok(Arc::new(Field::new(self.name(), dt, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ScalarFunctionArgs {
            args,
            number_rows,
            return_field,
            config_options,
            ..
        } = args;
        if !(2..=3).contains(&args.len()) {
            return exec_err!(
                "`{}` function requires 2 or 3 arguments, got {}",
                Self::FROM_JSON_NAME,
                args.len()
            );
        }
        let schema = return_field.data_type();
        if let Some(short) = short_circuit_first_arg_empty_or_null(&args, schema, number_rows)? {
            return Ok(short);
        }
        let Some(first_arg) = args.first() else {
            return exec_err!(
                "`{}` function requires 2 or 3 arguments, got 0",
                Self::FROM_JSON_NAME
            );
        };
        match schema {
            DataType::Struct(_) | DataType::Map(_, _) | DataType::List(_) => {}
            other => {
                return exec_err!(
                    "`{}` function doesn't support target schema type {}",
                    Self::FROM_JSON_NAME,
                    other
                );
            }
        }

        let options = FromJsonOptions::from_columnar(
            args.get(2),
            &self.session_timezone,
            config_options.as_ref(),
        )?;
        let all_scalars = args.iter().all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = StringArgAccessor::try_from_columnar(
            first_arg,
            if all_scalars { 1 } else { number_rows },
        )?;
        let array = parse_rows(&rows, schema, &options)?;
        if all_scalars {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(array))
        }
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let is_str_or_null = |dt: &DataType| {
            let leaf = unwrap_dictionary_and_ree(dt);
            leaf.is_string() || leaf.is_null()
        };
        let is_str = |dt: &DataType| unwrap_dictionary_and_ree(dt).is_string();
        match arg_types {
            [json_dt, schema_dt] if is_str_or_null(json_dt) && is_str(schema_dt) => {
                Ok(vec![DataType::Utf8, DataType::Utf8])
            }
            [json_dt, schema_dt, opts_dt] if is_str_or_null(json_dt) && is_str(schema_dt) => {
                let coerced_opts = coerce_string_options_map(opts_dt, Self::FROM_JSON_NAME)?;
                Ok(vec![DataType::Utf8, DataType::Utf8, coerced_opts])
            }
            _ => plan_err!(
                "`{}` function requires 2 or 3 arguments, got {}",
                Self::FROM_JSON_NAME,
                arg_types.len()
            ),
        }
    }
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetName: JSON-to-Arrow parsing logic inspired by DataFusion Comet
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion-comet/blob/6211315511b12905fcce48c24b3f849d16e49fcd/native/spark-expr/src/json_funcs/from_json.rs#L132-L192
fn parse_rows(
    rows: &StringArgAccessor,
    schema: &DataType,
    options: &FromJsonOptions,
) -> Result<ArrayRef> {
    let mut builder = create_builder(schema, rows.len())?;
    for i in 0..rows.len() {
        let Some(json_str) = rows.value_at(i) else {
            append_to_builder(&mut builder, &Value::Null, options)?;
            continue;
        };
        match serde_json::from_str::<serde_json::Value>(json_str) {
            Ok(value) if is_top_level_match(&builder, &value) => {
                append_to_builder(&mut builder, &value, options)?;
            }
            Ok(value) if is_arr_and_obj_match(&builder, &value) => {
                let arr_wrapped_struct = Value::Array(vec![value]);
                append_to_builder(&mut builder, &arr_wrapped_struct, options)?;
            }
            _ => append_permissive_parse_error(&mut builder, options)?,
        }
    }
    finish_builder(builder)
}
// SPDX-SnippetEnd

fn is_top_level_match(builder: &FieldBuilder, value: &Value) -> bool {
    matches!(
        (builder, value),
        (FieldBuilder::Struct { .. }, Value::Object(_))
            | (FieldBuilder::List { .. }, Value::Array(_))
            | (FieldBuilder::Map { .. }, Value::Object(_))
    )
}

fn is_arr_and_obj_match(builder: &FieldBuilder, value: &Value) -> bool {
    matches!(
        (builder, value),
        (FieldBuilder::List { .. }, Value::Object(_))
    )
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetName: Field builder logic inspired by DataFusion Comet
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion-comet/blob/6211315511b12905fcce48c24b3f849d16e49fcd/native/spark-expr/src/json_funcs/from_json.rs#L195-L403
#[derive(Debug)]
enum FieldBuilder {
    Boolean(BooleanBuilder),
    Date32(Date32Builder),
    Date64(Date64Builder),
    Decimal128 {
        builder: Decimal128Builder,
        precision: u8,
        scale: i8,
    },
    Float32(Float32Builder),
    Float64(Float64Builder),
    Int8(Int8Builder),
    Int16(Int16Builder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    List {
        field: Arc<Field>,
        offsets: Vec<i32>,
        values: Box<FieldBuilder>,
        nulls: Vec<bool>,
    },
    LargeString(LargeStringBuilder),
    Map {
        field: Arc<Field>,
        keys: Box<FieldBuilder>,
        values: Box<FieldBuilder>,
        offsets: Vec<i32>,
        nulls: Vec<bool>,
        ordered: bool,
    },
    String(StringBuilder),
    Struct {
        fields: Fields,
        nested_builders: Vec<FieldBuilder>,
        nulls: Vec<bool>,
    },
    Timestamp {
        unit: TimeUnit,
        tz: Option<Arc<str>>,
        values: Vec<i64>,
        nulls: NullBufferBuilder,
    },
    Time {
        unit: TimeUnit,
        values: Vec<Option<i64>>,
    },
    Unsupported {
        data_type: DataType,
        count: usize,
    },
}

fn create_builder(data_type: &DataType, capacity: usize) -> Result<FieldBuilder> {
    match data_type {
        DataType::Boolean => Ok(FieldBuilder::Boolean(BooleanBuilder::with_capacity(
            capacity,
        ))),
        DataType::Date32 => Ok(FieldBuilder::Date32(Date32Builder::with_capacity(capacity))),
        DataType::Date64 => Ok(FieldBuilder::Date64(Date64Builder::with_capacity(capacity))),
        DataType::Decimal128(precision, scale) => {
            let builder = Decimal128Builder::with_capacity(capacity)
                .with_precision_and_scale(*precision, *scale)?;
            Ok(FieldBuilder::Decimal128 {
                builder,
                precision: *precision,
                scale: *scale,
            })
        }
        DataType::Float32 => Ok(FieldBuilder::Float32(Float32Builder::with_capacity(
            capacity,
        ))),
        DataType::Float64 => Ok(FieldBuilder::Float64(Float64Builder::with_capacity(
            capacity,
        ))),
        DataType::Int8 => Ok(FieldBuilder::Int8(Int8Builder::with_capacity(capacity))),
        DataType::Int16 => Ok(FieldBuilder::Int16(Int16Builder::with_capacity(capacity))),
        DataType::Int32 => Ok(FieldBuilder::Int32(Int32Builder::with_capacity(capacity))),
        DataType::Int64 => Ok(FieldBuilder::Int64(Int64Builder::with_capacity(capacity))),
        DataType::List(field) => {
            let values = create_builder(field.data_type(), capacity)?;
            let mut offsets = Vec::with_capacity(capacity + 1);
            offsets.push(0);
            Ok(FieldBuilder::List {
                field: field.clone(),
                offsets,
                values: Box::new(values),
                nulls: Vec::with_capacity(capacity),
            })
        }
        DataType::LargeUtf8 => Ok(FieldBuilder::LargeString(
            LargeStringBuilder::with_capacity(capacity, 0),
        )),
        DataType::Map(field, ordered) => {
            let (keys_field, values_field) = match field.data_type() {
                DataType::Struct(fields) => match (fields.first(), fields.get(1)) {
                    (Some(k), Some(v)) => (k.clone(), v.clone()),
                    _ => {
                        return exec_err!(
                            "`{}` map struct must have 2 fields",
                            FromJson::FROM_JSON_NAME
                        );
                    }
                },
                other => {
                    return exec_err!(
                        "Unreachable: `{}` function handled map field that should be a struct but is {:#?}",
                        FromJson::FROM_JSON_NAME,
                        other
                    );
                }
            };
            let keys_builder = create_builder(keys_field.data_type(), capacity)?;
            let values_builder = create_builder(values_field.data_type(), capacity)?;
            let mut offsets = Vec::with_capacity(capacity + 1);
            offsets.push(0);
            Ok(FieldBuilder::Map {
                field: field.clone(),
                keys: Box::new(keys_builder),
                values: Box::new(values_builder),
                offsets,
                nulls: Vec::with_capacity(capacity),
                ordered: *ordered,
            })
        }
        DataType::Struct(fields) => {
            let nested_builders = fields
                .iter()
                .map(|f| create_builder(f.data_type(), capacity))
                .collect::<Result<Vec<_>>>()?;
            Ok(FieldBuilder::Struct {
                fields: fields.clone(),
                nested_builders,
                nulls: Vec::with_capacity(capacity),
            })
        }
        DataType::Utf8 => Ok(FieldBuilder::String(StringBuilder::with_capacity(
            capacity, 0,
        ))),
        DataType::Time32(unit) | DataType::Time64(unit) => Ok(FieldBuilder::Time {
            unit: *unit,
            values: Vec::with_capacity(capacity),
        }),
        DataType::Timestamp(unit, tz) => Ok(FieldBuilder::Timestamp {
            unit: *unit,
            tz: tz.clone(),
            values: Vec::with_capacity(capacity),
            nulls: NullBufferBuilder::new(capacity),
        }),
        _ => Ok(FieldBuilder::Unsupported {
            data_type: data_type.clone(),
            count: 0,
        }),
    }
}

fn append_to_builder(
    builder: &mut FieldBuilder,
    value: &Value,
    options: &FromJsonOptions,
) -> Result<()> {
    match builder {
        FieldBuilder::Boolean(b) => match value {
            Value::Bool(bool) => b.append_value(*bool),
            _ => b.append_null(),
        },
        FieldBuilder::Date32(b) => match value {
            Value::String(s) => match parse_structured_date32(s, &options.temporal) {
                Ok(days) => b.append_value(days),
                Err(_) => b.append_null(),
            },
            _ => b.append_null(),
        },
        FieldBuilder::Date64(b) => match value {
            Value::String(s) => match parse_structured_date32(s, &options.temporal)
                .ok()
                .and_then(|d| i64::from(d).checked_mul(MILLIS_PER_DAY))
            {
                Some(ms) => b.append_value(ms),
                None => b.append_null(),
            },
            _ => b.append_null(),
        },
        FieldBuilder::Decimal128 {
            builder,
            precision,
            scale,
        } => {
            match value {
                Value::Number(n) => {
                    let decimal128 = parse_decimal_to_i128(&n.to_string(), *precision, *scale)?;
                    builder.append_value(decimal128);
                }
                Value::String(s) => {
                    let decimal128 = parse_decimal_to_i128(s, *precision, *scale)?;
                    builder.append_value(decimal128);
                }
                _ => builder.append_null(),
            };
        }
        FieldBuilder::Float32(b) => match value {
            Value::Number(num) => b.append_option(num.as_f64().map(|f| f as f32)),
            _ => b.append_null(),
        },
        FieldBuilder::Float64(b) => match value {
            Value::Number(num) => b.append_option(num.as_f64()),
            _ => b.append_null(),
        },
        FieldBuilder::Int8(b) => match value {
            Value::Number(num) => b.append_option(num.as_i64().map(|n| n as i8)),
            _ => b.append_null(),
        },
        FieldBuilder::Int16(b) => match value {
            Value::Number(num) => b.append_option(num.as_i64().map(|n| n as i16)),
            _ => b.append_null(),
        },
        FieldBuilder::Int32(b) => match value {
            Value::Number(num) => b.append_option(num.as_i64().map(|n| n as i32)),
            _ => b.append_null(),
        },
        FieldBuilder::Int64(b) => match value {
            Value::Number(num) => b.append_option(num.as_i64()),
            _ => b.append_null(),
        },
        FieldBuilder::LargeString(b) => match value {
            Value::String(string) => b.append_value(string),
            Value::Number(num) => b.append_value(num.to_string()),
            Value::Bool(bool) => b.append_value(bool.to_string()),
            Value::Object(_) | Value::Array(_) => b.append_value(value.to_string()),
            _ => b.append_null(),
        },
        FieldBuilder::List {
            offsets,
            values,
            nulls,
            ..
        } => match value {
            Value::Array(arr) => {
                nulls.push(true);
                for val in arr.iter() {
                    append_to_builder(values, val, options)?;
                }
                let curr_len = offsets.last().copied().unwrap_or(0) + arr.len() as i32;
                offsets.push(curr_len);
            }
            _ => {
                nulls.push(false);
                offsets.push(offsets.last().copied().unwrap_or(0));
            }
        },
        FieldBuilder::Map {
            keys,
            values,
            nulls,
            offsets,
            ..
        } => match value {
            Value::Object(obj) => {
                nulls.push(true);
                for (k, v) in obj.iter() {
                    append_to_builder(keys, &Value::String(k.clone()), options)?;
                    append_to_builder(values, v, options)?;
                }
                let curr_len = offsets.last().copied().unwrap_or(0) + obj.len() as i32;
                offsets.push(curr_len);
            }
            _ => {
                nulls.push(false);
                offsets.push(offsets.last().copied().unwrap_or(0));
            }
        },
        FieldBuilder::String(b) => match value {
            Value::String(string) => b.append_value(string),
            Value::Number(num) => b.append_value(num.to_string()),
            Value::Bool(bool) => b.append_value(bool.to_string()),
            Value::Object(_) | Value::Array(_) => b.append_value(value.to_string()),
            _ => b.append_null(),
        },
        FieldBuilder::Struct {
            fields,
            nested_builders,
            nulls,
        } => match value {
            Value::Object(obj) => {
                nulls.push(true);
                for (field, nested_builder) in fields.iter().zip(nested_builders.iter_mut()) {
                    let val = obj.get(field.name()).unwrap_or(&Value::Null);
                    append_to_builder(nested_builder, val, options)?;
                }
            }
            _ => {
                nulls.push(false);
                for nested_builder in nested_builders.iter_mut() {
                    append_to_builder(nested_builder, &Value::Null, options)?;
                }
            }
        },
        FieldBuilder::Timestamp {
            unit,
            tz,
            values,
            nulls,
        } => {
            let is_ltz = tz.is_some();
            let parsed = match value {
                Value::String(s) => {
                    parse_structured_timestamp(s, *unit, is_ltz, &options.temporal).ok()
                }
                // Spark `JacksonParser.scala:389` rejects numeric epoch shorthand for
                // `TimestampLTZNanosType` and `TimestampNTZType`.
                Value::Number(num) if is_ltz && *unit != TimeUnit::Nanosecond => num
                    .as_i64()
                    .and_then(|s| s.checked_mul(ticks_per_second(*unit))),
                _ => None,
            };
            match parsed {
                Some(ticks) => {
                    values.push(ticks);
                    nulls.append_non_null();
                }
                None => {
                    values.push(0);
                    nulls.append_null();
                }
            }
        }
        FieldBuilder::Time { unit, values } => {
            let parsed = match value {
                Value::String(s) => parse_structured_time_nanos(s, &options.temporal)
                    .ok()
                    .map(|ns| ns.div_euclid(NANOS_PER_SECOND / ticks_per_second(*unit))),
                _ => None,
            };
            values.push(parsed);
        }
        FieldBuilder::Unsupported { count, .. } => *count += 1,
    };
    Ok(())
}

fn append_permissive_parse_error(
    builder: &mut FieldBuilder,
    options: &FromJsonOptions,
) -> Result<()> {
    match builder {
        FieldBuilder::Struct {
            nested_builders,
            nulls,
            ..
        } => {
            nulls.push(true);
            for nested_builder in nested_builders.iter_mut() {
                append_to_builder(nested_builder, &Value::Null, options)?;
            }
        }
        FieldBuilder::Map { offsets, nulls, .. } | FieldBuilder::List { offsets, nulls, .. } => {
            nulls.push(false);
            offsets.push(offsets.last().copied().unwrap_or(0));
        }
        other => {
            return internal_err!("this function shouldn't act on builder type: {other:?}");
        }
    };
    Ok(())
}

fn finish_builder(builder: FieldBuilder) -> Result<ArrayRef> {
    match builder {
        FieldBuilder::Boolean(mut b) => Ok(Arc::new(b.finish())),
        FieldBuilder::Date32(mut b) => Ok(Arc::new(b.finish())),
        FieldBuilder::Date64(mut b) => Ok(Arc::new(b.finish())),
        FieldBuilder::Decimal128 { mut builder, .. } => Ok(Arc::new(builder.finish())),
        FieldBuilder::Float32(mut b) => Ok(Arc::new(b.finish())),
        FieldBuilder::Float64(mut b) => Ok(Arc::new(b.finish())),
        FieldBuilder::LargeString(mut b) => Ok(Arc::new(b.finish())),
        FieldBuilder::Int8(mut b) => Ok(Arc::new(b.finish())),
        FieldBuilder::Int16(mut b) => Ok(Arc::new(b.finish())),
        FieldBuilder::Int32(mut b) => Ok(Arc::new(b.finish())),
        FieldBuilder::Int64(mut b) => Ok(Arc::new(b.finish())),
        FieldBuilder::List {
            field,
            offsets,
            values,
            nulls,
        } => {
            let array_ref = finish_builder(*values)?;
            Ok(Arc::new(ListArray::try_new(
                field,
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                array_ref,
                Some(NullBuffer::from(nulls)),
            )?))
        }
        FieldBuilder::Map {
            field,
            keys,
            values,
            offsets,
            nulls,
            ordered,
        } => {
            let finished_keys = finish_builder(*keys)?;
            let finished_values = finish_builder(*values)?;
            let fields = match field.data_type() {
                DataType::Struct(fields) => Ok(fields),
                other => exec_err!(
                    "Unreachable: `{}` function handled map field that should be a struct but is {:#?}",
                    FromJson::FROM_JSON_NAME,
                    other
                ),
            }?;
            let struct_array =
                StructArray::try_new(fields.clone(), vec![finished_keys, finished_values], None)?;
            Ok(Arc::new(MapArray::try_new(
                field,
                OffsetBuffer::new(ScalarBuffer::from(offsets)),
                struct_array,
                Some(NullBuffer::from(nulls)),
                ordered,
            )?))
        }
        FieldBuilder::String(mut b) => Ok(Arc::new(b.finish())),
        FieldBuilder::Struct {
            fields,
            nested_builders,
            nulls,
        } => {
            let arrays = nested_builders
                .into_iter()
                .map(finish_builder)
                .collect::<Result<Vec<_>>>()?;
            Ok(Arc::new(StructArray::try_new(
                fields,
                arrays,
                Some(NullBuffer::from(nulls)),
            )?))
        }
        FieldBuilder::Timestamp {
            unit,
            tz,
            values,
            mut nulls,
        } => Ok(finish_timestamp_array(
            ScalarBuffer::from(values),
            nulls.finish(),
            unit,
            tz,
        )),
        FieldBuilder::Time { unit, values } => Ok(match unit {
            TimeUnit::Second => Arc::new(
                values
                    .into_iter()
                    .map(|v| v.and_then(|x| i32::try_from(x).ok()))
                    .collect::<PrimitiveArray<Time32SecondType>>(),
            ),
            TimeUnit::Millisecond => Arc::new(
                values
                    .into_iter()
                    .map(|v| v.and_then(|x| i32::try_from(x).ok()))
                    .collect::<PrimitiveArray<Time32MillisecondType>>(),
            ),
            TimeUnit::Microsecond => Arc::new(
                values
                    .into_iter()
                    .collect::<PrimitiveArray<Time64MicrosecondType>>(),
            ),
            TimeUnit::Nanosecond => Arc::new(
                values
                    .into_iter()
                    .collect::<PrimitiveArray<Time64NanosecondType>>(),
            ),
        }),
        FieldBuilder::Unsupported { data_type, count } => Ok(new_null_array(&data_type, count)),
    }
}
// SPDX-SnippetEnd

fn parse_decimal_to_i128(
    input: &str,
    precision: u8,
    scale: i8,
) -> Result<<Decimal128Type as ArrowPrimitiveType>::Native> {
    let s = input.trim();
    if s.is_empty() {
        return Err(DataFusionError::Execution(
            "Failed to parse decimal: empty string".to_string(),
        ));
    }

    let (negative, rest) = if let Some(rest) = s.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = s.strip_prefix('+') {
        (false, rest)
    } else {
        (false, s)
    };

    let (mantissa, exponent) = if let Some((m, e)) = rest.split_once(['e', 'E']) {
        let exp: i32 = e.parse().map_err(|err| {
            DataFusionError::Execution(format!("Failed to parse decimal exponent: {err}"))
        })?;
        (m, exp)
    } else {
        (rest, 0)
    };

    let (int_part, frac_part) = if let Some((i, f)) = mantissa.split_once('.') {
        (i, f)
    } else {
        (mantissa, "")
    };

    if int_part.is_empty() && frac_part.is_empty() {
        return Err(DataFusionError::Execution(
            "Failed to parse decimal: missing digits".to_string(),
        ));
    }
    if !int_part.bytes().all(|b| b.is_ascii_digit())
        || !frac_part.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(DataFusionError::Execution(format!(
            "Failed to parse decimal: invalid digits in '{input}'"
        )));
    }

    let effective_scale = frac_part.len() as i32 - exponent;
    let scale_delta = scale as i32 - effective_scale;

    let digits = format!("{int_part}{frac_part}");
    let digits = digits.trim_start_matches('0');
    let coefficient: i128 = if digits.is_empty() {
        0
    } else {
        digits.parse::<i128>().map_err(|err| {
            DataFusionError::Execution(format!("Failed to parse decimal coefficient: {err}"))
        })?
    };

    let unscaled = if scale_delta >= 0 {
        coefficient.checked_mul(10_i128.checked_pow(scale_delta as u32).ok_or_else(|| {
            DataFusionError::Execution("Decimal scaling overflowed i128".to_string())
        })?)
    } else {
        let divisor = 10_i128.checked_pow((-scale_delta) as u32).ok_or_else(|| {
            DataFusionError::Execution("Decimal scaling overflowed i128".to_string())
        })?;
        let quotient = coefficient / divisor;
        let remainder = coefficient % divisor;
        if remainder
            .checked_mul(2)
            .map(|twice| twice >= divisor)
            .unwrap_or(true)
        {
            quotient.checked_add(1)
        } else {
            Some(quotient)
        }
    }
    .ok_or_else(|| DataFusionError::Execution("Decimal scaling overflowed i128".to_string()))?;

    let result = if negative {
        unscaled.checked_neg().ok_or_else(|| {
            DataFusionError::Execution("Decimal negation overflowed i128".to_string())
        })?
    } else {
        unscaled
    };

    let digit_count = if result == 0 {
        1u32
    } else {
        result.unsigned_abs().to_string().len() as u32
    };
    if digit_count > precision as u32 {
        return Err(DataFusionError::Execution(format!(
            "Decimal value '{input}' exceeds declared precision {precision} and scale {scale}"
        )));
    }

    Ok(result)
}

fn resolve_json_schema(
    schema: &str,
    session_timezone: &str,
    timestamp_ntz: bool,
) -> Result<DataType> {
    let schema = schema.trim();

    if schema.starts_with('{') || schema.starts_with('"') {
        return parse_spark_json_schema(schema, session_timezone, timestamp_ntz);
    }

    let data_type = sail_sql_analyzer::data_type::parse_schema(schema)
        .map_err(|e| DataFusionError::Plan(format!("Failed to parse schema '{schema}': {e}")))?;
    resolve_arrow_data_type(&data_type, session_timezone, timestamp_ntz)
}

fn parse_spark_json_schema(
    schema: &str,
    session_timezone: &str,
    timestamp_ntz: bool,
) -> Result<DataType> {
    let mut json_data_type: JsonDataType = serde_json::from_str(schema)
        .map_err(|e| DataFusionError::Plan(format!("Failed to parse JSON schema: {e}")))?;
    normalize_json_schema_for_decoding(&mut json_data_type)?;
    let data_type = spec::DataType::try_from(json_data_type)
        .map_err(|e| DataFusionError::Plan(e.to_string()))?;
    resolve_arrow_data_type(&data_type, session_timezone, timestamp_ntz)
}

fn normalize_json_schema_for_decoding(data_type: &mut JsonDataType) -> Result<()> {
    match data_type {
        JsonDataType::Struct { fields, .. } => {
            for field in fields {
                field.metadata = None;
                normalize_json_schema_for_decoding(&mut field.r#type)?;
            }
        }
        JsonDataType::Array { element_type, .. } => {
            normalize_json_schema_for_decoding(element_type)?;
        }
        JsonDataType::Map {
            key_type,
            value_type,
            ..
        } => {
            normalize_json_schema_for_decoding(key_type)?;
            normalize_json_schema_for_decoding(value_type)?;
        }
        JsonDataType::Udt { sql_type, .. } => {
            *data_type = *sql_type.take().ok_or_else(|| {
                DataFusionError::Plan("UDT type missing 'sqlType' field".to_string())
            })?;
            normalize_json_schema_for_decoding(data_type)?;
        }
        JsonDataType::FixedDecimal { precision, scale } => {
            let precision =
                u8::try_from(*precision).map_err(|e| DataFusionError::Plan(e.to_string()))?;
            let scale = i8::try_from(*scale).map_err(|e| DataFusionError::Plan(e.to_string()))?;
            validate_decimal_precision_and_scale::<Decimal128Type>(precision, scale)?;
        }
        JsonDataType::Time {
            precision: Some(precision),
        } => {
            *precision = match *precision {
                0 => 0,
                1..=3 => 3,
                4..=6 => 6,
                7..=9 => 9,
                other => other,
            };
        }
        _ => {}
    }
    Ok(())
}

fn resolve_arrow_data_type(
    dt: &spec::DataType,
    session_timezone: &str,
    timestamp_ntz: bool,
) -> Result<DataType> {
    let resolver = sail_common_datafusion::data_type::DataTypeResolver {
        session_timezone: Arc::from(session_timezone),
        default_timestamp_ltz: !timestamp_ntz,
        use_large_var_types: false,
    };
    let dt = match dt {
        spec::DataType::UserDefined { sql_type, .. } => sql_type,
        dt => dt,
    };
    resolver
        .resolve_data_type(dt)
        .map_err(|e| DataFusionError::Plan(e.to_string()))
}
