// SPDX-License-Identifier: Apache-2.0

use std::fmt;
use std::sync::Arc;

use datafusion::arrow::array::*;
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use datafusion::arrow::compute::kernels::cast_utils::parse_decimal;
use datafusion::arrow::datatypes::*;
use datafusion::error::{DataFusionError, Result};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{ScalarValue, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature,
};
use datafusion_expr_common::signature::Volatility;
use half::f16;
use jiter::{Jiter, Peek};
use sail_common::datetime::calendar::{MILLIS_PER_DAY, ticks_per_second};
use sail_common::spec;
use sail_common_datafusion::data_type::unwrap_dictionary_and_ree;
use sail_common_spark::data_type::JsonDataType;

use crate::scalar::datetime::utils::common::{
    StringArgAccessor, finish_timestamp_array, scalar_str_ref,
};
use crate::scalar::utils::structured::{
    NullEntryPolicy, PinnedTimeZone, StructuredOptionsMap, StructuredTemporalOptions,
    TimeArrayBuilder, coerce_string_options_map, parse_structured_date32,
    parse_structured_time_nanos, parse_structured_timestamp, resolve_structured_data_type,
    short_circuit_first_arg_empty_or_null,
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

    pub fn default_timestamp_ntz(&self) -> bool {
        self.default_timestamp_ntz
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
        let array = parse_rows(&rows, return_field.as_ref(), &options)?;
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

#[derive(Clone, Debug)]
enum JsonVal<'a> {
    Null,
    Bool(bool),
    /// Exact raw JSON number token sliced from the input string (zero `f64` precision loss).
    Number(&'a str),
    String(String),
    Array(Vec<JsonVal<'a>>),
    /// Insertion-ordered deduplicated entries (`last-wins` on duplicate keys).
    Object(Vec<(String, JsonVal<'a>)>),
}

impl<'a> JsonVal<'a> {
    fn get_field(&self, name: &str) -> Option<&JsonVal<'a>> {
        match self {
            Self::Object(entries) => entries.iter().find_map(|(k, v)| (k == name).then_some(v)),
            _ => None,
        }
    }
}

impl fmt::Display for JsonVal<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("null"),
            Self::Bool(b) => write!(f, "{b}"),
            Self::Number(raw) => f.write_str(raw),
            Self::String(s) => {
                let escaped = serde_json::to_string(s).map_err(|_| fmt::Error)?;
                f.write_str(&escaped)
            }
            Self::Array(items) => {
                f.write_str("[")?;
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        f.write_str(",")?;
                    }
                    write!(f, "{item}")?;
                }
                f.write_str("]")
            }
            Self::Object(entries) => {
                f.write_str("{")?;
                for (i, (k, v)) in entries.iter().enumerate() {
                    if i > 0 {
                        f.write_str(",")?;
                    }
                    let escaped_k = serde_json::to_string(k).map_err(|_| fmt::Error)?;
                    write!(f, "{escaped_k}:{v}")?;
                }
                f.write_str("}")
            }
        }
    }
}

const MAX_JSON_DEPTH: usize = 128;

fn parse_jiter_val<'a>(jiter: &mut Jiter<'a>, peek: Peek, depth: usize) -> Option<JsonVal<'a>> {
    if depth >= MAX_JSON_DEPTH {
        return None;
    }
    match peek {
        Peek::Null => {
            jiter.known_null().ok()?;
            Some(JsonVal::Null)
        }
        Peek::True | Peek::False => Some(JsonVal::Bool(jiter.known_bool(peek).ok()?)),
        Peek::String => Some(JsonVal::String(jiter.known_str().ok()?.to_owned())),
        Peek::Array => {
            let mut items = Vec::new();
            let mut next = jiter.known_array().ok()?;
            while let Some(elem_peek) = next {
                items.push(parse_jiter_val(jiter, elem_peek, depth + 1)?);
                next = jiter.array_step().ok()?;
            }
            Some(JsonVal::Array(items))
        }
        Peek::Object => {
            let mut entries: Vec<(String, JsonVal<'a>)> = Vec::new();
            let mut next = jiter.known_object().ok()?;
            while let Some(key_ref) = next {
                let key = key_ref.to_owned();
                let val_peek = jiter.peek().ok()?;
                let val = parse_jiter_val(jiter, val_peek, depth + 1)?;
                if let Some(existing) = entries.iter_mut().find(|(k, _)| k == &key) {
                    existing.1 = val;
                } else {
                    entries.push((key, val));
                }
                next = jiter.next_key().ok()?;
            }
            Some(JsonVal::Object(entries))
        }
        _ => {
            let start = jiter.current_index();
            jiter.known_number_bytes(peek).ok()?;
            let raw = std::str::from_utf8(jiter.slice_to_current(start)).ok()?;
            Some(JsonVal::Number(raw))
        }
    }
}

fn parse_json_str(json_str: &str) -> Option<JsonVal<'_>> {
    let mut jiter = Jiter::new(json_str.as_bytes());
    let peek = jiter.peek().ok()?;
    let val = parse_jiter_val(&mut jiter, peek, 0)?;
    jiter.finish().ok()?;
    Some(val)
}

// SPDX-SnippetBegin
// SPDX-License-Identifier: Apache-2.0
// SPDX-SnippetName: JSON-to-Arrow parsing logic inspired by DataFusion Comet
// SPDX-SnippetComment: Credit: https://github.com/apache/datafusion-comet/blob/6211315511b12905fcce48c24b3f849d16e49fcd/native/spark-expr/src/json_funcs/from_json.rs#L132-L192
fn parse_rows(
    rows: &StringArgAccessor,
    return_field: &Field,
    options: &FromJsonOptions,
) -> Result<ArrayRef> {
    let mut builder = create_builder(return_field, rows.len())?;
    for i in 0..rows.len() {
        let Some(json_str) = rows.value_at(i) else {
            append_to_builder(&mut builder, &JsonVal::Null, options)?;
            continue;
        };
        match parse_json_str(json_str) {
            Some(value) if is_top_level_match(&builder, &value) => {
                append_to_builder(&mut builder, &value, options)?;
            }
            Some(value) if is_arr_and_obj_match(&builder, &value) => {
                let arr_wrapped_struct = JsonVal::Array(vec![value]);
                append_to_builder(&mut builder, &arr_wrapped_struct, options)?;
            }
            _ => append_permissive_parse_error(&mut builder, options)?,
        }
    }
    finish_builder(builder)
}
// SPDX-SnippetEnd

fn is_top_level_match(builder: &FieldBuilder, value: &JsonVal<'_>) -> bool {
    matches!(
        (builder, value),
        (FieldBuilder::Struct { .. }, JsonVal::Object(_))
            | (FieldBuilder::List { .. }, JsonVal::Array(_))
            | (FieldBuilder::Map { .. }, JsonVal::Object(_))
    )
}

fn is_arr_and_obj_match(builder: &FieldBuilder, value: &JsonVal<'_>) -> bool {
    matches!(
        (builder, value),
        (FieldBuilder::List { .. }, JsonVal::Object(_))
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
    Decimal32 {
        builder: Decimal32Builder,
        precision: u8,
        scale: i8,
    },
    Decimal64 {
        builder: Decimal64Builder,
        precision: u8,
        scale: i8,
    },
    Decimal128 {
        builder: Decimal128Builder,
        precision: u8,
        scale: i8,
    },
    Decimal256 {
        builder: Decimal256Builder,
        precision: u8,
        scale: i8,
    },
    Float16(Float16Builder),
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
    Time(TimeArrayBuilder),
    Unsupported {
        data_type: DataType,
        count: usize,
    },
}

fn create_builder(target_field: &Field, capacity: usize) -> Result<FieldBuilder> {
    let data_type = target_field.data_type();
    match data_type {
        DataType::Boolean => Ok(FieldBuilder::Boolean(BooleanBuilder::with_capacity(
            capacity,
        ))),
        DataType::Date32 => Ok(FieldBuilder::Date32(Date32Builder::with_capacity(capacity))),
        DataType::Date64 => Ok(FieldBuilder::Date64(Date64Builder::with_capacity(capacity))),
        DataType::Decimal32(precision, scale) => {
            let builder = Decimal32Builder::with_capacity(capacity)
                .with_precision_and_scale(*precision, *scale)?;
            Ok(FieldBuilder::Decimal32 {
                builder,
                precision: *precision,
                scale: *scale,
            })
        }
        DataType::Decimal64(precision, scale) => {
            let builder = Decimal64Builder::with_capacity(capacity)
                .with_precision_and_scale(*precision, *scale)?;
            Ok(FieldBuilder::Decimal64 {
                builder,
                precision: *precision,
                scale: *scale,
            })
        }
        DataType::Decimal128(precision, scale) => {
            let builder = Decimal128Builder::with_capacity(capacity)
                .with_precision_and_scale(*precision, *scale)?;
            Ok(FieldBuilder::Decimal128 {
                builder,
                precision: *precision,
                scale: *scale,
            })
        }
        DataType::Decimal256(precision, scale) => {
            let builder = Decimal256Builder::with_capacity(capacity)
                .with_precision_and_scale(*precision, *scale)?;
            Ok(FieldBuilder::Decimal256 {
                builder,
                precision: *precision,
                scale: *scale,
            })
        }
        DataType::Float16 => Ok(FieldBuilder::Float16(Float16Builder::with_capacity(
            capacity,
        ))),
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
            let values = create_builder(field.as_ref(), capacity)?;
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
            let keys_builder = create_builder(keys_field.as_ref(), capacity)?;
            let values_builder = create_builder(values_field.as_ref(), capacity)?;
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
                .map(|f| create_builder(f.as_ref(), capacity))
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
        DataType::Time32(_) | DataType::Time64(_) => Ok(FieldBuilder::Time(
            TimeArrayBuilder::try_from_field(target_field, capacity)?,
        )),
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
    value: &JsonVal<'_>,
    options: &FromJsonOptions,
) -> Result<()> {
    match builder {
        FieldBuilder::Boolean(b) => match value {
            JsonVal::Bool(bool) => b.append_value(*bool),
            _ => b.append_null(),
        },
        FieldBuilder::Date32(b) => match value {
            JsonVal::String(s) => match parse_structured_date32(s, &options.temporal) {
                Ok(days) => b.append_value(days),
                Err(_) => b.append_null(),
            },
            _ => b.append_null(),
        },
        FieldBuilder::Date64(b) => match value {
            JsonVal::String(s) => match parse_structured_date32(s, &options.temporal)
                .ok()
                .and_then(|d| i64::from(d).checked_mul(MILLIS_PER_DAY))
            {
                Some(ms) => b.append_value(ms),
                None => b.append_null(),
            },
            _ => b.append_null(),
        },
        FieldBuilder::Decimal32 {
            builder,
            precision,
            scale,
        } => append_json_decimal::<Decimal32Type>(builder, value, *precision, *scale)?,
        FieldBuilder::Decimal64 {
            builder,
            precision,
            scale,
        } => append_json_decimal::<Decimal64Type>(builder, value, *precision, *scale)?,
        FieldBuilder::Decimal128 {
            builder,
            precision,
            scale,
        } => append_json_decimal::<Decimal128Type>(builder, value, *precision, *scale)?,
        FieldBuilder::Decimal256 {
            builder,
            precision,
            scale,
        } => append_json_decimal::<Decimal256Type>(builder, value, *precision, *scale)?,
        FieldBuilder::Float16(b) => match value {
            JsonVal::Number(raw) => b.append_option(
                raw.parse::<f64>()
                    .ok()
                    .filter(|f| f.is_finite())
                    .map(f16::from_f64),
            ),
            _ => b.append_null(),
        },
        FieldBuilder::Float32(b) => match value {
            JsonVal::Number(raw) => b.append_option(
                raw.parse::<f64>()
                    .ok()
                    .filter(|f| f.is_finite())
                    .map(|f| f as f32),
            ),
            _ => b.append_null(),
        },
        FieldBuilder::Float64(b) => match value {
            JsonVal::Number(raw) => {
                b.append_option(raw.parse::<f64>().ok().filter(|f| f.is_finite()))
            }
            _ => b.append_null(),
        },
        FieldBuilder::Int8(b) => match value {
            JsonVal::Number(raw) => b.append_option(raw.parse::<i64>().ok().map(|n| n as i8)),
            _ => b.append_null(),
        },
        FieldBuilder::Int16(b) => match value {
            JsonVal::Number(raw) => b.append_option(raw.parse::<i64>().ok().map(|n| n as i16)),
            _ => b.append_null(),
        },
        FieldBuilder::Int32(b) => match value {
            JsonVal::Number(raw) => b.append_option(raw.parse::<i64>().ok().map(|n| n as i32)),
            _ => b.append_null(),
        },
        FieldBuilder::Int64(b) => match value {
            JsonVal::Number(raw) => b.append_option(raw.parse::<i64>().ok()),
            _ => b.append_null(),
        },
        FieldBuilder::LargeString(b) => match value {
            JsonVal::String(string) => b.append_value(string),
            JsonVal::Number(raw) => b.append_value(raw),
            JsonVal::Bool(bool) => b.append_value(bool.to_string()),
            JsonVal::Object(_) | JsonVal::Array(_) => b.append_value(value.to_string()),
            JsonVal::Null => b.append_null(),
        },
        FieldBuilder::List {
            offsets,
            values,
            nulls,
            ..
        } => match value {
            JsonVal::Array(arr) => {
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
            JsonVal::Object(obj) => {
                nulls.push(true);
                for (k, v) in obj.iter() {
                    append_to_builder(keys, &JsonVal::String(k.clone()), options)?;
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
            JsonVal::String(string) => b.append_value(string),
            JsonVal::Number(raw) => b.append_value(raw),
            JsonVal::Bool(bool) => b.append_value(bool.to_string()),
            JsonVal::Object(_) | JsonVal::Array(_) => b.append_value(value.to_string()),
            JsonVal::Null => b.append_null(),
        },
        FieldBuilder::Struct {
            fields,
            nested_builders,
            nulls,
        } => match value {
            JsonVal::Object(_) => {
                nulls.push(true);
                for (field, nested_builder) in fields.iter().zip(nested_builders.iter_mut()) {
                    let val = value.get_field(field.name()).unwrap_or(&JsonVal::Null);
                    append_to_builder(nested_builder, val, options)?;
                }
            }
            _ => {
                nulls.push(false);
                for nested_builder in nested_builders.iter_mut() {
                    append_to_builder(nested_builder, &JsonVal::Null, options)?;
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
                JsonVal::String(s) => {
                    parse_structured_timestamp(s, *unit, is_ltz, &options.temporal).ok()
                }
                // Spark `JacksonParser.scala:389` rejects numeric epoch shorthand for
                // `TimestampLTZNanosType` and `TimestampNTZType`.
                JsonVal::Number(raw) if is_ltz && *unit != TimeUnit::Nanosecond => raw
                    .parse::<i64>()
                    .ok()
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
        FieldBuilder::Time(tb) => {
            let parsed = match value {
                JsonVal::String(s) => parse_structured_time_nanos(s, &options.temporal).ok(),
                _ => None,
            };
            match parsed {
                Some(ns) if tb.append_nanos(ns).is_ok() => {}
                _ => tb.append_null(),
            }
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
                append_to_builder(nested_builder, &JsonVal::Null, options)?;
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
        FieldBuilder::Decimal32 { mut builder, .. } => Ok(Arc::new(builder.finish())),
        FieldBuilder::Decimal64 { mut builder, .. } => Ok(Arc::new(builder.finish())),
        FieldBuilder::Decimal128 { mut builder, .. } => Ok(Arc::new(builder.finish())),
        FieldBuilder::Decimal256 { mut builder, .. } => Ok(Arc::new(builder.finish())),
        FieldBuilder::Float16(mut b) => Ok(Arc::new(b.finish())),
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
        FieldBuilder::Time(tb) => Ok(tb.finish()),
        FieldBuilder::Unsupported { data_type, count } => Ok(new_null_array(&data_type, count)),
    }
}
// SPDX-SnippetEnd

fn append_json_decimal<T: DecimalType>(
    builder: &mut PrimitiveBuilder<T>,
    value: &JsonVal<'_>,
    precision: u8,
    scale: i8,
) -> Result<()> {
    match value {
        JsonVal::Number(raw) => {
            let parsed = parse_decimal::<T>(raw, precision, scale)
                .map_err(|e| DataFusionError::Execution(e.to_string()))?;
            builder.append_value(parsed);
        }
        JsonVal::String(s) => {
            let parsed = parse_decimal::<T>(s, precision, scale)
                .map_err(|e| DataFusionError::Execution(e.to_string()))?;
            builder.append_value(parsed);
        }
        _ => builder.append_null(),
    }
    Ok(())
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
    resolve_structured_data_type(&data_type, session_timezone, timestamp_ntz)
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
    resolve_structured_data_type(&data_type, session_timezone, timestamp_ntz)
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
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_json_schema(schema: &str, session_timezone: &str) -> Result<DataType> {
        resolve_json_schema(schema, session_timezone, false)
    }

    #[test]
    fn test_from_json_is_stable() {
        let udf = FromJson::new(Arc::from("UTC"));
        assert_eq!(udf.signature().volatility, Volatility::Stable);
    }

    #[test]
    fn test_parse_timestamp_keeps_values_beyond_chrono_range() -> Result<()> {
        let temporal =
            StructuredTemporalOptions::new(&PinnedTimeZone::new("UTC"), &ConfigOptions::default())?;
        assert_eq!(
            parse_structured_timestamp(
                "294247-01-10T04:00:54.775807Z",
                TimeUnit::Microsecond,
                true,
                &temporal,
            )?,
            i64::MAX
        );
        assert_eq!(
            parse_structured_timestamp(
                "294247-01-10T04:00:54.775807Z",
                TimeUnit::Millisecond,
                true,
                &temporal,
            )?,
            i64::MAX / 1_000
        );
        assert_eq!(
            parse_structured_timestamp(
                "294247-01-10T04:00:54.775807Z",
                TimeUnit::Second,
                true,
                &temporal,
            )?,
            i64::MAX / 1_000_000
        );
        assert!(
            parse_structured_timestamp(
                "294247-01-10T04:00:54.775807Z",
                TimeUnit::Nanosecond,
                true,
                &temporal,
            )
            .is_err()
        );
        assert_eq!(
            parse_structured_timestamp(
                "294247-01-10T04:00:54.775807",
                TimeUnit::Microsecond,
                false,
                &temporal,
            )?,
            i64::MAX
        );
        Ok(())
    }

    #[test]
    fn test_parsed_timestamp_floors_negative_values() -> Result<()> {
        let temporal =
            StructuredTemporalOptions::new(&PinnedTimeZone::new("UTC"), &ConfigOptions::default())?;
        assert_eq!(
            parse_structured_timestamp(
                "1969-12-31T23:59:59.999999Z",
                TimeUnit::Second,
                true,
                &temporal,
            )?,
            -1
        );
        assert_eq!(
            parse_structured_timestamp(
                "1969-12-31T23:59:59.999999Z",
                TimeUnit::Millisecond,
                true,
                &temporal,
            )?,
            -1
        );
        assert_eq!(
            parse_structured_timestamp(
                "1969-12-31T23:59:59.999999Z",
                TimeUnit::Microsecond,
                true,
                &temporal,
            )?,
            -1
        );
        assert_eq!(
            parse_structured_timestamp(
                "1969-12-31T23:59:59.999999Z",
                TimeUnit::Nanosecond,
                true,
                &temporal,
            )?,
            -1_000
        );
        Ok(())
    }

    #[test]
    fn test_parse_simple_spark_json_schema_string() -> Result<()> {
        let data_type = parse_json_schema(r#""integer""#, "UTC")?;
        assert_eq!(data_type, DataType::Int32);
        Ok(())
    }

    #[test]
    fn test_parse_struct_spark_json_schema_string() -> Result<()> {
        let schema = r#"{
            "type":"struct",
            "fields":[
                {"name":"a","type":"integer","nullable":true,"metadata":{}},
                {"name":"b","type":"string","nullable":false,"metadata":{}}
            ]
        }"#;

        let data_type = parse_json_schema(schema, "UTC")?;
        assert_eq!(
            data_type,
            DataType::Struct(Fields::from(vec![
                Arc::new(Field::new("a", DataType::Int32, true)),
                Arc::new(Field::new("b", DataType::Utf8, false)),
            ]))
        );
        Ok(())
    }

    #[test]
    fn test_parse_array_spark_json_schema_string() -> Result<()> {
        let schema = r#"{"type":"array","elementType":"integer","containsNull":true}"#;

        let data_type = parse_json_schema(schema, "UTC")?;
        assert_eq!(
            data_type,
            DataType::List(Arc::new(Field::new("item", DataType::Int32, true)))
        );
        Ok(())
    }

    #[test]
    fn test_parse_map_spark_json_schema_string() -> Result<()> {
        let schema = r#"{
            "type":"map",
            "keyType":"string",
            "valueType":"integer",
            "valueContainsNull":true
        }"#;

        let data_type = parse_json_schema(schema, "UTC")?;
        assert_eq!(
            data_type,
            DataType::Map(
                Arc::new(Field::new(
                    "entries",
                    DataType::Struct(Fields::from(vec![
                        Arc::new(Field::new("key", DataType::Utf8, false)),
                        Arc::new(Field::new("value", DataType::Int32, true)),
                    ])),
                    false,
                )),
                false,
            )
        );
        Ok(())
    }

    #[test]
    fn test_parse_decimal_spark_json_schema_string() -> Result<()> {
        let simple_decimal = parse_json_schema(r#""decimal(10,2)""#, "UTC")?;
        assert_eq!(simple_decimal, DataType::Decimal128(10, 2));

        let struct_schema = r#"{
            "type":"struct",
            "fields":[
                {"name":"amount","type":"decimal(12,4)","nullable":false,"metadata":{}}
            ]
        }"#;
        let struct_decimal = parse_json_schema(struct_schema, "UTC")?;
        assert_eq!(
            struct_decimal,
            DataType::Struct(Fields::from(vec![Arc::new(Field::new(
                "amount",
                DataType::Decimal128(12, 4),
                false,
            ))]))
        );
        Ok(())
    }

    #[test]
    fn test_parse_bare_decimal_json_schema_string() -> Result<()> {
        let dt = parse_json_schema(r#""decimal""#, "UTC")?;
        assert_eq!(dt, DataType::Decimal128(10, 0));
        Ok(())
    }

    #[test]
    fn test_parse_invalid_decimal_precision_json_schema() {
        let result = parse_json_schema(r#""decimal(50,2)""#, "UTC");
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_parameterized_spark_json_type_strings() -> Result<()> {
        assert_eq!(
            parse_json_schema(r#""decimal(10, 2)""#, "UTC")?,
            DataType::Decimal128(10, 2)
        );
        assert_eq!(
            parse_json_schema(r#""time""#, "UTC")?,
            DataType::Time64(TimeUnit::Microsecond)
        );
        for p in 0..=6 {
            assert_eq!(
                parse_json_schema(&format!(r#""time({p})""#), "UTC")?,
                DataType::Time64(TimeUnit::Microsecond)
            );
        }
        for p in 7..=9 {
            assert_eq!(
                parse_json_schema(&format!(r#""time({p})""#), "UTC")?,
                DataType::Time64(TimeUnit::Nanosecond)
            );
        }
        assert_eq!(parse_json_schema(r#""char(10)""#, "UTC")?, DataType::Utf8);
        assert_eq!(
            parse_json_schema(r#""varchar(20)""#, "UTC")?,
            DataType::Utf8
        );
        Ok(())
    }

    #[test]
    fn test_parse_interval_spark_json_type_strings() -> Result<()> {
        assert_eq!(
            parse_json_schema(r#""interval""#, "UTC")?,
            DataType::Interval(IntervalUnit::MonthDayNano)
        );
        assert_eq!(
            parse_json_schema(r#""interval year""#, "UTC")?,
            DataType::Interval(IntervalUnit::YearMonth)
        );
        assert_eq!(
            parse_json_schema(r#""interval year to month""#, "UTC")?,
            DataType::Interval(IntervalUnit::YearMonth)
        );
        assert_eq!(
            parse_json_schema(r#""interval day""#, "UTC")?,
            DataType::Duration(TimeUnit::Microsecond)
        );
        assert_eq!(
            parse_json_schema(r#""interval day to second""#, "UTC")?,
            DataType::Duration(TimeUnit::Microsecond)
        );
        Ok(())
    }

    #[test]
    fn test_parse_variant_and_geospatial_spark_json_type_strings() -> Result<()> {
        assert_eq!(
            parse_json_schema(r#""variant""#, "UTC")?,
            DataType::Struct(Fields::from(vec![
                Arc::new(Field::new("value", DataType::Binary, false)),
                Arc::new(sail_common_datafusion::variant::variant_metadata_field(
                    DataType::Binary,
                    false
                )),
            ]))
        );
        assert_eq!(
            parse_json_schema(r#""geometry(4326)""#, "UTC")?,
            DataType::Binary
        );
        assert_eq!(
            parse_json_schema(r#""geometry(ANY)""#, "UTC")?,
            DataType::Binary
        );
        assert_eq!(
            parse_json_schema(r#""geography(4326, spherical)""#, "UTC")?,
            DataType::Binary
        );
        assert_eq!(
            parse_json_schema(r#""geography(ANY, spherical)""#, "UTC")?,
            DataType::Binary
        );
        Ok(())
    }

    #[test]
    fn test_parse_udt_spark_json_schema_uses_sql_type() -> Result<()> {
        let schema = r#"{
            "type":"udt",
            "pyClass":"example.PointUDT",
            "serializedClass":"abc",
            "sqlType":{
                "type":"struct",
                "fields":[
                    {"name":"x","type":"double","nullable":false,"metadata":{}},
                    {"name":"y","type":"double","nullable":false,"metadata":{}}
                ]
            }
        }"#;
        assert_eq!(
            parse_json_schema(schema, "UTC")?,
            DataType::Struct(Fields::from(vec![
                Arc::new(Field::new("x", DataType::Float64, false)),
                Arc::new(Field::new("y", DataType::Float64, false)),
            ]))
        );
        Ok(())
    }

    #[test]
    fn test_parse_all_simple_json_types() -> Result<()> {
        assert_eq!(parse_json_schema(r#""null""#, "UTC")?, DataType::Null);
        assert_eq!(parse_json_schema(r#""boolean""#, "UTC")?, DataType::Boolean);
        assert_eq!(parse_json_schema(r#""byte""#, "UTC")?, DataType::Int8);
        assert_eq!(parse_json_schema(r#""tinyint""#, "UTC")?, DataType::Int8);
        assert_eq!(parse_json_schema(r#""short""#, "UTC")?, DataType::Int16);
        assert_eq!(parse_json_schema(r#""smallint""#, "UTC")?, DataType::Int16);
        assert_eq!(parse_json_schema(r#""int""#, "UTC")?, DataType::Int32);
        assert_eq!(parse_json_schema(r#""long""#, "UTC")?, DataType::Int64);
        assert_eq!(parse_json_schema(r#""bigint""#, "UTC")?, DataType::Int64);
        assert_eq!(parse_json_schema(r#""float""#, "UTC")?, DataType::Float32);
        assert_eq!(parse_json_schema(r#""double""#, "UTC")?, DataType::Float64);
        assert_eq!(parse_json_schema(r#""string""#, "UTC")?, DataType::Utf8);
        assert_eq!(parse_json_schema(r#""binary""#, "UTC")?, DataType::Binary);
        assert_eq!(parse_json_schema(r#""date""#, "UTC")?, DataType::Date32);
        assert_eq!(
            parse_json_schema(r#""timestamp_ntz""#, "UTC")?,
            DataType::Timestamp(TimeUnit::Microsecond, None)
        );
        Ok(())
    }

    #[test]
    fn test_parse_timestamp_json_respects_timezone() -> Result<()> {
        let dt = parse_json_schema(r#""timestamp""#, "America/New_York")?;
        assert_eq!(
            dt,
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("America/New_York")))
        );

        let dt = parse_json_schema(r#""timestamp_ltz""#, "Europe/London")?;
        assert_eq!(
            dt,
            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("Europe/London")))
        );
        Ok(())
    }

    #[test]
    fn test_parse_unsupported_json_type_errors() {
        let result = parse_json_schema(r#""unsupported_type""#, "UTC");
        assert!(result.is_err());
        let err_msg = result
            .as_ref()
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(
            err_msg.contains("Failed to parse JSON schema"),
            "unexpected error message: {err_msg}"
        );
    }

    #[test]
    fn test_parse_invalid_json_schema_errors() {
        let result = parse_json_schema(r#"{"type":"struct""#, "UTC");
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_nested_struct_json_schema() -> Result<()> {
        let schema = r#"{
            "type":"struct",
            "fields":[{
                "name":"outer",
                "type":{
                    "type":"struct",
                    "fields":[
                        {"name":"inner","type":"integer","nullable":true,"metadata":{}}
                    ]
                },
                "nullable":true,
                "metadata":{}
            }]
        }"#;
        let dt = parse_json_schema(schema, "UTC")?;
        assert_eq!(
            dt,
            DataType::Struct(Fields::from(vec![Arc::new(Field::new(
                "outer",
                DataType::Struct(Fields::from(vec![Arc::new(Field::new(
                    "inner",
                    DataType::Int32,
                    true,
                ))])),
                true,
            ))]))
        );
        Ok(())
    }

    #[test]
    fn test_parse_ddl_schema_fallback() -> Result<()> {
        let dt = parse_json_schema("a INT, b DOUBLE", "UTC")?;
        assert_eq!(
            dt,
            DataType::Struct(Fields::from(vec![
                Arc::new(Field::new("a", DataType::Int32, true)),
                Arc::new(Field::new("b", DataType::Float64, true)),
            ]))
        );
        Ok(())
    }

    #[test]
    fn test_parse_ddl_array_schema() -> Result<()> {
        let dt = parse_json_schema("ARRAY<INT>", "UTC")?;
        assert!(matches!(dt, DataType::List(_)));
        Ok(())
    }

    #[test]
    fn test_parse_ddl_map_schema() -> Result<()> {
        let dt = parse_json_schema("MAP<STRING, INT>", "UTC")?;
        assert!(matches!(dt, DataType::Map(_, _)));
        Ok(())
    }
}
