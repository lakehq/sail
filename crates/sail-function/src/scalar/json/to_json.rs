// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::sync::Arc;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryViewArray, BooleanArray, Date32Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, LargeListArray, LargeStringArray, ListArray, MapArray, StringArray, StringBuilder,
    StringViewArray, StructArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use datafusion::arrow::datatypes::{
    DataType, Decimal128Type, Decimal256Type, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, i256,
};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature, Volatility,
};
use datafusion_functions::utils::make_scalar_function;
use indexmap::IndexMap;
use sail_common::spec::{SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME};
use serde::{Serialize, Serializer};
use serde_json::Number;
use serde_json::value::RawValue;

use crate::scalar::datetime::utils::format::DateTimeFormat;
use crate::utils::nested::opt_downcast_arg;

enum JsonValue {
    Null,
    Bool(bool),
    Number(Number),
    RawNumber(Box<RawValue>),
    String(String),
    Array(Vec<JsonValue>),
    Object(IndexMap<String, JsonValue>),
}

impl Serialize for JsonValue {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match self {
            Self::Null => serializer.serialize_unit(),
            Self::Bool(v) => serializer.serialize_bool(*v),
            Self::Number(v) => v.serialize(serializer),
            Self::RawNumber(v) => v.serialize(serializer),
            Self::String(v) => serializer.serialize_str(v),
            Self::Array(v) => v.serialize(serializer),
            Self::Object(v) => serializer.collect_map(v),
        }
    }
}

/// Macro to simplify downcasting arrays and extracting values as JSON
macro_rules! downcast_and_convert {
    ($array:expr_2021, $index:expr_2021, $array_type:ty, $convert:expr_2021) => {{
        let arr = $array
            .as_any()
            .downcast_ref::<$array_type>()
            .ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(format!(
                    "Failed to downcast to {}",
                    stringify!($array_type)
                ))
            })?;
        Ok($convert(arr.value($index)))
    }};
}

/// Options for to_json function
#[derive(Debug, PartialEq, Eq, Hash)]
struct ToJsonOptions {
    timezone: Arc<str>,
    timestamp_format: DateTimeFormat,
    timestamp_ntz_format: DateTimeFormat,
    date_format: DateTimeFormat,
    sort_keys: bool,
}

impl ToJsonOptions {
    pub const TIMESTAMP_FORMAT_OPTION: &'static str = "timestampFormat";
    pub const DATE_FORMAT_OPTION: &'static str = "dateFormat";
    pub const SORT_KEYS_OPTION: &'static str = "sortKeys";
    // Default ISO 8601 format with timezone offset (not Z)
    // Using Java DateTimeFormatter patterns
    pub const TIMESTAMP_FORMAT_DEFAULT: &'static str = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX";
    pub const TIMESTAMP_NTZ_FORMAT_DEFAULT: &'static str = "yyyy-MM-dd'T'HH:mm:ss.SSS";
    pub const DATE_FORMAT_DEFAULT: &'static str = "yyyy-MM-dd";

    /// Build ToJsonOptions from a DataFusion MapArray of key-value pairs.
    fn from_map(map: &MapArray, session_timezone: &Arc<str>) -> Result<Self> {
        let format = |option, default: &str| {
            DateTimeFormat::for_formatting(
                find_key_value(map, option).as_deref().unwrap_or(default),
            )
        };
        let sort_keys = find_key_value(map, Self::SORT_KEYS_OPTION)
            .as_deref()
            .map(parse_boolean_option)
            .transpose()?
            .unwrap_or(false);

        Ok(Self {
            timezone: find_key_value(map, "timeZone")
                .map_or_else(|| Arc::clone(session_timezone), Arc::from),
            timestamp_format: format(
                Self::TIMESTAMP_FORMAT_OPTION,
                Self::TIMESTAMP_FORMAT_DEFAULT,
            )?,
            timestamp_ntz_format: format("timestampNTZFormat", Self::TIMESTAMP_NTZ_FORMAT_DEFAULT)?,
            date_format: format(Self::DATE_FORMAT_OPTION, Self::DATE_FORMAT_DEFAULT)?,
            sort_keys,
        })
    }
}

impl Default for ToJsonOptions {
    #[expect(clippy::expect_used)]
    fn default() -> Self {
        Self {
            timezone: Arc::from("UTC"),
            timestamp_format: DateTimeFormat::for_formatting(Self::TIMESTAMP_FORMAT_DEFAULT)
                .expect("default timestamp format should be valid"),
            timestamp_ntz_format: DateTimeFormat::for_formatting(
                Self::TIMESTAMP_NTZ_FORMAT_DEFAULT,
            )
            .expect("default timestamp NTZ format should be valid"),
            date_format: DateTimeFormat::for_formatting(Self::DATE_FORMAT_DEFAULT)
                .expect("default date format should be valid"),
            sort_keys: false,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ToJson {
    session_timezone: Arc<str>,
    signature: Signature,
    aliases: [String; 1],
}

impl ToJson {
    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
            signature: Signature::new(
                TypeSignature::OneOf(vec![TypeSignature::Any(1), TypeSignature::Any(2)]),
                Volatility::Immutable,
            ),
            aliases: ["to_json".to_string()],
        }
    }
}

impl ScalarUDFImpl for ToJson {
    fn name(&self) -> &str {
        self.aliases[0].as_str()
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        // If input is a Variant struct, use the shared variant-to-JSON conversion
        // (Spark's to_json supports Variant input and ignores options for it)
        if let Some(field) = args.arg_fields.first()
            && matches!(field.data_type(), DataType::Struct(_))
            && crate::scalar::variant::utils::helper::try_field_as_variant_array(field).is_ok()
        {
            let result = crate::scalar::variant::variant_to_json::variant_to_json_columnar(
                &args.args[0],
                &sail_common_datafusion::utils::datetime::SparkZone::parse(&self.session_timezone)?,
            )?;
            // variant_to_json_columnar returns Utf8View, but to_json promises Utf8
            return match result {
                ColumnarValue::Scalar(ScalarValue::Utf8View(v)) => {
                    Ok(ColumnarValue::Scalar(ScalarValue::Utf8(v)))
                }
                ColumnarValue::Array(arr) => Ok(ColumnarValue::Array(arrow::compute::cast(
                    &arr,
                    &DataType::Utf8,
                )?)),
                other => Ok(other),
            };
        }
        make_scalar_function(
            |arrays| to_json_inner(arrays, &self.session_timezone),
            vec![],
        )(&args.args)
    }
}

/// Core implementation of the `to_json` function logic.
///
/// # Parameters
/// - `args`: An array of input arrays, where:
///   - `args[0]` is the value to convert to JSON (struct, map, array, etc.)
///   - `args[1]` (optional) is a `MapArray` of options like timestampFormat, dateFormat, etc.
fn to_json_inner(args: &[ArrayRef], session_timezone: &Arc<str>) -> Result<ArrayRef> {
    if args.is_empty() || args.len() > 2 {
        return Err(datafusion_common::DataFusionError::Plan(
            "to_json requires 1 or 2 arguments".to_string(),
        ));
    }

    let options = if let Some(opts_array) = args.get(1) {
        let map_array = opt_downcast_arg!(opts_array, MapArray).ok_or_else(|| {
            datafusion_common::DataFusionError::Plan(
                "[INVALID_OPTIONS.NON_MAP_FUNCTION] Invalid options: Must use the `map()` function for options.".to_string(),
            )
        })?;
        ToJsonOptions::from_map(map_array, session_timezone)?
    } else {
        ToJsonOptions {
            timezone: Arc::clone(session_timezone),
            ..Default::default()
        }
    };

    array_to_json_strings(&args[0], &options)
}

fn array_to_json_strings(array: &ArrayRef, options: &ToJsonOptions) -> Result<ArrayRef> {
    let mut builder = StringBuilder::with_capacity(array.len(), array.get_buffer_memory_size());

    for i in 0..array.len() {
        if array.is_null(i) {
            builder.append_null();
        } else {
            let json_value = array_value_to_json(array, i, options)?;
            let json_string = serde_json::to_string(&json_value)
                .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
            builder.append_value(&json_string);
        }
    }

    Ok(Arc::new(builder.finish()))
}

fn array_value_to_json(
    array: &ArrayRef,
    index: usize,
    options: &ToJsonOptions,
) -> Result<JsonValue> {
    if array.is_null(index) {
        return Ok(JsonValue::Null);
    }

    match array.data_type() {
        DataType::Null => Ok(JsonValue::Null),
        DataType::Boolean => downcast_and_convert!(array, index, BooleanArray, JsonValue::Bool),
        DataType::Int8 => {
            downcast_and_convert!(array, index, Int8Array, |v: i8| JsonValue::Number(v.into()))
        }
        DataType::Int16 => {
            downcast_and_convert!(array, index, Int16Array, |v: i16| JsonValue::Number(
                v.into()
            ))
        }
        DataType::Int32 => {
            downcast_and_convert!(array, index, Int32Array, |v: i32| JsonValue::Number(
                v.into()
            ))
        }
        DataType::Int64 => {
            downcast_and_convert!(array, index, Int64Array, |v: i64| JsonValue::Number(
                v.into()
            ))
        }
        DataType::UInt8 => {
            downcast_and_convert!(array, index, UInt8Array, |v: u8| JsonValue::Number(
                v.into()
            ))
        }
        DataType::UInt16 => {
            downcast_and_convert!(array, index, UInt16Array, |v: u16| JsonValue::Number(
                v.into()
            ))
        }
        DataType::UInt32 => {
            downcast_and_convert!(array, index, UInt32Array, |v: u32| JsonValue::Number(
                v.into()
            ))
        }
        DataType::UInt64 => {
            downcast_and_convert!(array, index, UInt64Array, |v: u64| JsonValue::Number(
                v.into()
            ))
        }
        DataType::Float32 => {
            downcast_and_convert!(array, index, Float32Array, |v: f32| number_from_f64(
                v as f64
            ))
        }
        DataType::Float64 => {
            downcast_and_convert!(array, index, Float64Array, |v: f64| number_from_f64(v))
        }
        DataType::Utf8 => {
            downcast_and_convert!(array, index, StringArray, |v: &str| JsonValue::String(
                v.to_string()
            ))
        }
        DataType::LargeUtf8 => {
            downcast_and_convert!(array, index, LargeStringArray, |v: &str| {
                JsonValue::String(v.to_string())
            })
        }
        DataType::Utf8View => {
            downcast_and_convert!(array, index, StringViewArray, |v: &str| JsonValue::String(
                v.to_string()
            ))
        }
        DataType::Date32 => {
            let arr = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(|| {
                    datafusion_common::DataFusionError::Internal(
                        "Failed to downcast to Date32Array".to_string(),
                    )
                })?;
            let days = arr.value(index);
            Ok(JsonValue::String(format_date(days, &options.date_format)))
        }
        DataType::Decimal128(_, scale) => {
            let arr = array.as_primitive::<Decimal128Type>();
            decimal_128_to_json_number(arr.value(index), *scale)
        }
        DataType::Decimal256(_, scale) => {
            let arr = array.as_primitive::<Decimal256Type>();
            decimal_256_to_json_number(arr.value(index), *scale)
        }
        DataType::Timestamp(unit, tz) => {
            let value = match unit {
                TimeUnit::Second => array.as_primitive::<TimestampSecondType>().value(index),
                TimeUnit::Millisecond => array
                    .as_primitive::<TimestampMillisecondType>()
                    .value(index),
                TimeUnit::Microsecond => array
                    .as_primitive::<TimestampMicrosecondType>()
                    .value(index),
                TimeUnit::Nanosecond => {
                    array.as_primitive::<TimestampNanosecondType>().value(index)
                }
            };
            let formatted = crate::scalar::datetime::date_format::format_timestamp_value(
                value,
                unit,
                tz.as_ref().map(|_| &options.timezone),
                if tz.is_some() {
                    &options.timestamp_format
                } else {
                    &options.timestamp_ntz_format
                },
            )?;
            Ok(JsonValue::String(formatted))
        }
        DataType::Struct(_) => {
            let struct_array = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    datafusion_common::DataFusionError::Internal(
                        "Failed to downcast to StructArray".to_string(),
                    )
                })?;
            struct_to_json(struct_array, index, options)
        }
        DataType::Binary => {
            downcast_and_convert!(array, index, BinaryArray, |v: &[u8]| JsonValue::String(
                BASE64_STANDARD.encode(v)
            ))
        }
        DataType::BinaryView => {
            downcast_and_convert!(array, index, BinaryViewArray, |v: &[u8]| {
                JsonValue::String(BASE64_STANDARD.encode(v))
            })
        }
        DataType::FixedSizeBinary(_) => {
            downcast_and_convert!(array, index, FixedSizeBinaryArray, |v: &[u8]| {
                JsonValue::String(BASE64_STANDARD.encode(v))
            })
        }
        DataType::List(_) => {
            let list_array = array.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(
                    "Failed to downcast to ListArray".to_string(),
                )
            })?;
            list_to_json(list_array, index, options)
        }
        DataType::FixedSizeList(_, _) => {
            let values = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::FixedSizeListArray>()
                .ok_or_else(|| {
                    datafusion_common::DataFusionError::Internal(
                        "Failed to downcast to FixedSizeListArray".to_string(),
                    )
                })?
                .value(index);
            let mut json_values = Vec::with_capacity(values.len());
            for i in 0..values.len() {
                json_values.push(array_value_to_json(&values, i, options)?);
            }
            Ok(JsonValue::Array(json_values))
        }
        DataType::LargeList(_) => {
            let list_array = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| {
                    datafusion_common::DataFusionError::Internal(
                        "Failed to downcast to LargeListArray".to_string(),
                    )
                })?;
            let values = list_array.value(index);
            let mut json_values = Vec::with_capacity(values.len());
            for i in 0..values.len() {
                json_values.push(array_value_to_json(&values, i, options)?);
            }
            Ok(JsonValue::Array(json_values))
        }
        DataType::Map(_, _) => {
            let map_array = array.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(
                    "Failed to downcast to MapArray".to_string(),
                )
            })?;
            map_to_json(map_array, index, options)
        }
        dt => Err(datafusion_common::DataFusionError::NotImplemented(format!(
            "to_json does not support data type: {:?}",
            dt
        ))),
    }
}

fn struct_to_json(
    struct_array: &StructArray,
    row_index: usize,
    options: &ToJsonOptions,
) -> Result<JsonValue> {
    let fields = struct_array.fields();
    let columns = struct_array.columns();
    let sorted_indices = if options.sort_keys {
        let mut indices = (0..fields.len()).collect::<Vec<_>>();
        indices.sort_by(|left, right| {
            compare_spark_json_keys(fields[*left].name(), fields[*right].name())
        });
        Some(indices)
    } else {
        None
    };

    let mut map = IndexMap::with_capacity(fields.len());
    for position in 0..fields.len() {
        let field_index = sorted_indices
            .as_ref()
            .map_or(position, |indices| indices[position]);
        let field = &fields[field_index];
        let column = &columns[field_index];
        // NullArray has no validity buffer, so is_null() alone misses untyped NULLs.
        // TODO: Honor the ignoreNullFields option and spark.sql.jsonGenerator.ignoreNullFields.
        if column.data_type() != &DataType::Null && !column.is_null(row_index) {
            let value = array_value_to_json(column, row_index, options)?;
            map.insert(field.name().clone(), value);
        }
    }

    Ok(JsonValue::Object(map))
}

fn list_to_json(
    list_array: &ListArray,
    index: usize,
    options: &ToJsonOptions,
) -> Result<JsonValue> {
    let values = list_array.value(index);
    let mut json_values = Vec::with_capacity(values.len());

    for i in 0..values.len() {
        let value = array_value_to_json(&values, i, options)?;
        json_values.push(value);
    }

    Ok(JsonValue::Array(json_values))
}

fn map_to_json(map_array: &MapArray, index: usize, options: &ToJsonOptions) -> Result<JsonValue> {
    let entries = map_array.value(index);
    let struct_array = entries
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            datafusion_common::DataFusionError::Internal(
                "Map entries should be StructArray".to_string(),
            )
        })?;

    let keys = struct_array.column(0);
    let values = struct_array.column(1);

    let mut map = IndexMap::with_capacity(keys.len());
    if options.sort_keys {
        let mut entries = (0..keys.len())
            .map(|index| Ok((map_key_to_string(keys, index, options)?, index)))
            .collect::<Result<Vec<_>>>()?;
        entries.sort_by(|(left, _), (right, _)| compare_spark_json_keys(left, right));
        for (key, index) in entries {
            insert_json_map_value(&mut map, key, values, index, options)?;
        }
    } else {
        for index in 0..keys.len() {
            let key = map_key_to_string(keys, index, options)?;
            insert_json_map_value(&mut map, key, values, index, options)?;
        }
    }

    Ok(JsonValue::Object(map))
}

fn map_key_to_string(array: &ArrayRef, index: usize, options: &ToJsonOptions) -> Result<String> {
    // For map keys, Spark serializes structs as arrays of values (without field names)
    // e.g., named_struct('a', 1) becomes [1] instead of {"a":1}
    match map_key_to_json(array, index, options)? {
        JsonValue::String(value) => Ok(value),
        JsonValue::RawNumber(value) => Ok(value.get().to_string()),
        value => serde_json::to_string(&value)
            .map_err(|error| datafusion_common::DataFusionError::External(Box::new(error))),
    }
}

fn insert_json_map_value(
    map: &mut IndexMap<String, JsonValue>,
    key: String,
    values: &ArrayRef,
    index: usize,
    options: &ToJsonOptions,
) -> Result<()> {
    let value = array_value_to_json(values, index, options)?;
    map.insert(key, value);
    Ok(())
}

// Spark orders JSON keys with Java String ordering, which compares UTF-16 code units.
fn compare_spark_json_keys(left: &str, right: &str) -> Ordering {
    left.encode_utf16().cmp(right.encode_utf16())
}

/// Converts a map key to JSON. For struct keys, Spark serializes them as arrays
/// of values (without field names) rather than as objects.
fn map_key_to_json(array: &ArrayRef, index: usize, options: &ToJsonOptions) -> Result<JsonValue> {
    if array.is_null(index) {
        return Ok(JsonValue::Null);
    }

    // For struct keys, serialize as array of values (Spark behavior)
    if let DataType::Struct(_) = array.data_type() {
        let struct_array = array
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(
                    "Failed to downcast to StructArray".to_string(),
                )
            })?;
        return struct_to_values_array(struct_array, index, options);
    }

    // For other types, use normal conversion
    array_value_to_json(array, index, options)
}

/// Converts a struct to a JSON array of its values (without field names).
/// This is used for map keys where Spark expects [value1, value2, ...] format.
fn struct_to_values_array(
    struct_array: &StructArray,
    index: usize,
    options: &ToJsonOptions,
) -> Result<JsonValue> {
    let columns = struct_array.columns();
    let mut json_values = Vec::with_capacity(columns.len());

    for column in columns.iter() {
        let value = array_value_to_json(column, index, options)?;
        json_values.push(value);
    }

    Ok(JsonValue::Array(json_values))
}

fn format_date(days: i32, format: &DateTimeFormat) -> String {
    use crate::scalar::datetime::utils::format::{
        DateTimeFormatInput, TimePrecision, TimestampKind,
    };

    chrono::DateTime::from_timestamp(days as i64 * 24 * 3600, 0)
        .map(|date| {
            let input = DateTimeFormatInput {
                datetime: date.naive_utc(),
                timezone: None,
                zone_id: None,
                timestamp_kind: TimestampKind::Normal,
                precision: TimePrecision::Second,
            };
            format.format(input).unwrap_or_else(|_| days.to_string())
        })
        .unwrap_or_else(|| days.to_string())
}

/// Formats an unscaled decimal value matching Java `BigDecimal.toString()`
/// (used by Spark's `JacksonGenerator` when writing `DecimalType` numbers).
fn format_decimal_digits(is_negative: bool, digits: &str, scale: i8) -> String {
    if scale == 0 {
        return if is_negative {
            format!("-{digits}")
        } else {
            digits.to_string()
        };
    }

    let coeff_len = digits.len() as i64;
    let scale_i64 = i64::from(scale);
    let adjusted = -scale_i64 + (coeff_len - 1);

    let extra = if scale > 0 { scale as usize + 3 } else { 8 };
    let mut out = String::with_capacity(digits.len() + extra);
    if is_negative {
        out.push('-');
    }

    if scale >= 0 && adjusted >= -6 {
        let pad = scale_i64 - coeff_len;
        if pad >= 0 {
            out.push_str("0.");
            out.extend(std::iter::repeat_n('0', pad as usize));
            out.push_str(digits);
        } else {
            let split = (-pad) as usize;
            out.push_str(&digits[..split]);
            out.push('.');
            out.push_str(&digits[split..]);
        }
    } else {
        out.push_str(&digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        if adjusted != 0 {
            out.push('E');
            if adjusted > 0 {
                out.push('+');
            }
            out.push_str(&adjusted.to_string());
        }
    }

    out
}

fn format_decimal(value: i128, scale: i8) -> String {
    let digits = value.unsigned_abs().to_string();
    format_decimal_digits(value < 0, &digits, scale)
}

fn format_decimal_256(value: i256, scale: i8) -> String {
    let formatted = value.to_string();
    match formatted.strip_prefix('-') {
        Some(digits) => format_decimal_digits(true, digits, scale),
        None => format_decimal_digits(false, &formatted, scale),
    }
}

fn decimal_string_to_json_number(decimal_str: String) -> Result<JsonValue> {
    RawValue::from_string(decimal_str)
        .map(JsonValue::RawNumber)
        .map_err(|error| {
            datafusion_common::DataFusionError::Internal(format!(
                "Failed to encode decimal as JSON number: {error}"
            ))
        })
}

fn decimal_128_to_json_number(value: i128, scale: i8) -> Result<JsonValue> {
    decimal_string_to_json_number(format_decimal(value, scale))
}

fn decimal_256_to_json_number(value: i256, scale: i8) -> Result<JsonValue> {
    decimal_string_to_json_number(format_decimal_256(value, scale))
}

fn number_from_f64(value: f64) -> JsonValue {
    if value.is_nan() {
        return JsonValue::String("NaN".to_string());
    }
    if value.is_infinite() {
        return if value.is_sign_positive() {
            JsonValue::String("Infinity".to_string())
        } else {
            JsonValue::String("-Infinity".to_string())
        };
    }
    Number::from_f64(value)
        .map(JsonValue::Number)
        .unwrap_or_else(|| JsonValue::String(value.to_string()))
}

fn parse_boolean_option(value: &str) -> Result<bool> {
    match value.to_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => datafusion_common::exec_err!("For input string: \"{value}\""),
    }
}

/// Finds the index of a specified key in a MapArray.
fn find_key_index(options: &MapArray, search_key: &str) -> Option<usize> {
    options
        .entries()
        .column_by_name(SAIL_MAP_KEY_FIELD_NAME)
        .and_then(|x| x.as_any().downcast_ref::<StringArray>())
        .and_then(|x| {
            x.iter().enumerate().find(|(_, x)| {
                x.as_ref()
                    .is_some_and(|x| x.eq_ignore_ascii_case(search_key))
            })
        })
        .map(|(i, _)| i)
}

/// Retrieves the value associated with a specified key from a MapArray.
fn find_key_value(options: &MapArray, search_key: &str) -> Option<String> {
    if let Some(index) = find_key_index(options, search_key) {
        options
            .entries()
            .column_by_name(SAIL_MAP_VALUE_FIELD_NAME)
            .and_then(|x| x.as_any().downcast_ref::<StringArray>())
            .map(|values| values.value(index).to_string())
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Decimal128Array, Decimal256Array};
    use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
    use datafusion::arrow::datatypes::{Field, Fields};
    use sail_common::spec::SAIL_MAP_FIELD_NAME;

    use super::*;

    fn make_map_array(keys: ArrayRef, values: ArrayRef, offsets: Vec<i32>) -> Result<MapArray> {
        let fields = Fields::from(vec![
            Field::new(SAIL_MAP_KEY_FIELD_NAME, keys.data_type().clone(), false),
            Field::new(SAIL_MAP_VALUE_FIELD_NAME, values.data_type().clone(), true),
        ]);
        let entries = StructArray::try_new(fields.clone(), vec![keys, values], None)?;
        let entries_field = Arc::new(Field::new(
            SAIL_MAP_FIELD_NAME,
            DataType::Struct(fields),
            false,
        ));
        Ok(MapArray::try_new(
            entries_field,
            OffsetBuffer::new(ScalarBuffer::from(offsets)),
            entries,
            None,
            false,
        )?)
    }

    fn json_string(value: &JsonValue) -> Result<String> {
        serde_json::to_string(value)
            .map_err(|error| datafusion_common::DataFusionError::External(Box::new(error)))
    }

    #[test]
    fn sort_keys_recursively_orders_structs_inside_arrays() -> Result<()> {
        let nested_fields = Fields::from(vec![
            Field::new("zeta_inner", DataType::Utf8, false),
            Field::new("alpha_inner", DataType::Utf8, false),
        ]);
        let nested = StructArray::try_new(
            nested_fields,
            vec![
                Arc::new(StringArray::from(vec!["z"])),
                Arc::new(StringArray::from(vec!["a"])),
            ],
            None,
        )?;
        let list = ListArray::new(
            Arc::new(Field::new("element", nested.data_type().clone(), false)),
            OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 1])),
            Arc::new(nested),
            None,
        );
        let outer_fields = Fields::from(vec![
            Field::new("zeta", list.data_type().clone(), false),
            Field::new("alpha", DataType::Utf8, false),
            Field::new("mid", DataType::Utf8, false),
        ]);
        let outer = StructArray::try_new(
            outer_fields,
            vec![
                Arc::new(list),
                Arc::new(StringArray::from(vec!["a"])),
                Arc::new(StringArray::from(vec!["m"])),
            ],
            None,
        )?;

        let default_json = struct_to_json(&outer, 0, &ToJsonOptions::default())?;
        assert_eq!(
            json_string(&default_json)?,
            r#"{"zeta":[{"zeta_inner":"z","alpha_inner":"a"}],"alpha":"a","mid":"m"}"#
        );

        let sorted_json = struct_to_json(
            &outer,
            0,
            &ToJsonOptions {
                sort_keys: true,
                ..ToJsonOptions::default()
            },
        )?;
        assert_eq!(
            json_string(&sorted_json)?,
            r#"{"alpha":"a","mid":"m","zeta":[{"alpha_inner":"a","zeta_inner":"z"}]}"#
        );
        Ok(())
    }

    #[test]
    fn sort_keys_recursively_orders_maps() -> Result<()> {
        let nested = make_map_array(
            Arc::new(StringArray::from(vec![
                "zeta_inner",
                "alpha_inner",
                "zeta_inner",
                "alpha_inner",
            ])),
            Arc::new(StringArray::from(vec!["z", "a", "Z", "A"])),
            vec![0, 2, 4],
        )?;
        let outer = make_map_array(
            Arc::new(StringArray::from(vec!["zeta", "alpha"])),
            Arc::new(nested),
            vec![0, 2],
        )?;

        let default_json = map_to_json(&outer, 0, &ToJsonOptions::default())?;
        assert_eq!(
            json_string(&default_json)?,
            r#"{"zeta":{"zeta_inner":"z","alpha_inner":"a"},"alpha":{"zeta_inner":"Z","alpha_inner":"A"}}"#
        );

        let option_map = make_map_array(
            Arc::new(StringArray::from(vec![ToJsonOptions::SORT_KEYS_OPTION])),
            Arc::new(StringArray::from(vec!["TRUE"])),
            vec![0, 1],
        )?;
        let sorted_json = map_to_json(
            &outer,
            0,
            &ToJsonOptions::from_map(&option_map, &Arc::from("UTC"))?,
        )?;
        assert_eq!(
            json_string(&sorted_json)?,
            r#"{"alpha":{"alpha_inner":"A","zeta_inner":"Z"},"zeta":{"alpha_inner":"a","zeta_inner":"z"}}"#
        );
        Ok(())
    }

    #[test]
    fn sort_keys_uses_java_utf16_order() {
        assert_eq!(
            compare_spark_json_keys("\u{10000}", "\u{e000}"),
            Ordering::Less
        );
    }

    #[test]
    fn format_decimal_matches_spark_bigdecimal_rules() {
        let cases = [
            // Values in (-1, 0)
            (-50_i128, 2_i8, "-0.50"),
            (-5, 2, "-0.05"),
            (-1, 6, "-0.000001"),
            (-1_000, 9, "-0.000001000"),
            // Values <= -1 and positive < 1
            (-150, 2, "-1.50"),
            (5, 2, "0.05"),
            (1, 6, "0.000001"),
            // Trailing scale zeros
            (12_500_000_000, 9, "12.500000000"),
            (100, 2, "1.00"),
            (0, 2, "0.00"),
            (0, 6, "0.000000"),
            // Large 38-digit precision and i128::MIN
            (
                12_345_678_901_234_567_890_123_456_789,
                9,
                "12345678901234567890.123456789",
            ),
            (
                10_i128.pow(38) - 1,
                0,
                "99999999999999999999999999999999999999",
            ),
            (
                -(10_i128.pow(38) - 1),
                2,
                "-999999999999999999999999999999999999.99",
            ),
            (i128::MIN, 0, "-170141183460469231731687303715884105728"),
            (i128::MIN, 2, "-1701411834604692317316873037158841057.28"),
            // Scientific notation when adjusted < -6
            (0, 7, "0E-7"),
            (0, 9, "0E-9"),
            (-1, 7, "-1E-7"),
            (-1, 9, "-1E-9"),
            (-999, 9, "-9.99E-7"),
            (-100, 9, "-1.00E-7"),
            (1, 38, "1E-38"),
            // Zero scale
            (0, 0, "0"),
            (42, 0, "42"),
            (-42, 0, "-42"),
            // Negative scale
            (123, -2, "1.23E+4"),
            (-123, -2, "-1.23E+4"),
            (0, -2, "0E+2"),
            (-5, -1, "-5E+1"),
            (1, i8::MIN, "1E+128"),
        ];

        for (value, scale, expected) in cases {
            assert_eq!(
                format_decimal(value, scale),
                expected,
                "value={value}, scale={scale}"
            );
        }
    }

    #[test]
    fn decimal256_and_raw_number_json_serialization() -> Result<()> {
        let large_unscaled = "1234567890123456789012345678901234567890123456789"
            .parse::<i256>()
            .map_err(|error| datafusion_common::DataFusionError::External(Box::new(error)))?;

        assert_eq!(format_decimal_256(i256::from_i128(-50), 2), "-0.50");
        assert_eq!(format_decimal_256(i256::from_i128(-1), 9), "-1E-9");
        assert_eq!(
            format_decimal_256(large_unscaled, 9),
            "1234567890123456789012345678901234567890.123456789"
        );
        assert_eq!(
            format_decimal_256(i256::MIN, 2),
            "-578960446186580977117854925043439539266349923328202820197287920039565648199.68"
        );

        let row = StructArray::try_new(
            Fields::from(vec![
                Field::new("d128", DataType::Decimal128(10, 2), false),
                Field::new("d256", DataType::Decimal256(50, 9), false),
            ]),
            vec![
                Arc::new(Decimal128Array::from(vec![-50]).with_precision_and_scale(10, 2)?),
                Arc::new(
                    Decimal256Array::from(vec![large_unscaled]).with_precision_and_scale(50, 9)?,
                ),
            ],
            None,
        )?;
        let serialized = json_string(&struct_to_json(&row, 0, &ToJsonOptions::default())?)?;
        assert_eq!(
            serialized,
            r#"{"d128":-0.50,"d256":1234567890123456789012345678901234567890.123456789}"#
        );
        serde_json::from_str::<serde_json::Value>(&serialized)
            .map_err(|error| datafusion_common::DataFusionError::External(Box::new(error)))?;
        Ok(())
    }

    #[test]
    fn map_to_json_preserves_order_and_replaces_duplicate_keys() -> Result<()> {
        let map = make_map_array(
            Arc::new(StringArray::from(vec!["first", "second", "first"])),
            Arc::new(Int32Array::from(vec![1, 2, 3])),
            vec![0, 3],
        )?;
        let json = map_to_json(&map, 0, &ToJsonOptions::default())?;
        assert_eq!(json_string(&json)?, r#"{"first":3,"second":2}"#);
        Ok(())
    }
}
