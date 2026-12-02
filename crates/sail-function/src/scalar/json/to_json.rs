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
    DataType, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature, Volatility,
};
use datafusion_functions::utils::make_scalar_function;
use sail_common::spec::{SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME};
use serde::Serialize;
use serde::ser::SerializeMap;
use serde_json::value::RawValue;

use crate::scalar::datetime::utils::format::DateTimeFormat;
use crate::utils::nested::opt_downcast_arg;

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

enum JsonValue {
    Null,
    Bool(bool),
    Number(serde_json::Number),
    RawNumber(Box<RawValue>),
    String(String),
    Array(Vec<JsonValue>),
    Object(JsonObject),
}

struct JsonObject(Vec<(String, JsonValue)>);

impl JsonObject {
    fn new() -> Self {
        Self(Vec::new())
    }

    fn insert(&mut self, key: String, value: JsonValue) {
        if let Some(entry) = self.0.iter_mut().find(|(existing, _)| *existing == key) {
            entry.1 = value;
        } else {
            self.0.push((key, value));
        }
    }
}

impl Serialize for JsonObject {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (key, value) in &self.0 {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

impl Serialize for JsonValue {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        match self {
            JsonValue::Null => serializer.serialize_unit(),
            JsonValue::Bool(v) => serializer.serialize_bool(*v),
            JsonValue::Number(n) => n.serialize(serializer),
            JsonValue::RawNumber(raw) => raw.serialize(serializer),
            JsonValue::String(s) => serializer.serialize_str(s),
            JsonValue::Array(items) => items.serialize(serializer),
            JsonValue::Object(obj) => obj.serialize(serializer),
        }
    }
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
            downcast_and_convert!(array, index, LargeStringArray, |v: &str| JsonValue::String(
                v.to_string()
            ))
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
            let arr = array.as_primitive::<datafusion::arrow::datatypes::Decimal128Type>();
            let value = arr.value(index);
            decimal_to_json_number(value, *scale)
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
            downcast_and_convert!(array, index, BinaryViewArray, |v: &[u8]| JsonValue::String(
                BASE64_STANDARD.encode(v)
            ))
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

    let mut map = JsonObject::new();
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

    let mut map = JsonObject::new();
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
        value => serde_json::to_string(&value)
            .map_err(|error| datafusion_common::DataFusionError::External(Box::new(error))),
    }
}

fn insert_json_map_value(
    map: &mut JsonObject,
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

fn format_decimal(value: i128, scale: i8) -> String {
    match scale.cmp(&0) {
        Ordering::Equal => value.to_string(),
        Ordering::Less => {
            if value == 0 {
                "0".to_string()
            } else {
                let zeros = (-i16::from(scale)) as usize;
                format!("{value}{}", "0".repeat(zeros))
            }
        }
        Ordering::Greater => {
            let scale = scale as u32;
            let abs = value.unsigned_abs();
            let sign = if value < 0 { "-" } else { "" };
            if let Some(divisor) = 10_u128.checked_pow(scale) {
                let integer_part = abs / divisor;
                let fractional_part = abs % divisor;
                format!(
                    "{sign}{integer_part}.{fractional_part:0>width$}",
                    width = scale as usize
                )
            } else {
                let digits = abs.to_string();
                let pad = (scale as usize).saturating_sub(digits.len());
                format!("{sign}0.{}{digits}", "0".repeat(pad))
            }
        }
    }
}

fn decimal_to_json_number(value: i128, scale: i8) -> Result<JsonValue> {
    let decimal_str = format_decimal(value, scale);
    let raw = RawValue::from_string(decimal_str)
        .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
    Ok(JsonValue::RawNumber(raw))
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
    serde_json::Number::from_f64(value)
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

    use datafusion::arrow::array::Decimal128Array;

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
    fn decimal_to_json_preserves_sign_scale_and_precision() -> Result<()> {
        let small_neg = Arc::new(
            Decimal128Array::from(vec![-50_i128, -5, 0, 100, -150])
                .with_precision_and_scale(10, 2)?,
        );
        let wide = Arc::new(
            Decimal128Array::from(vec![
                12_500_000_000_i128,
                12_345_678_901_234_567_890_123_456_789_i128,
                -12_345_678_901_234_567_890_123_456_789_i128,
                -1_i128,
                0_i128,
            ])
            .with_precision_and_scale(38, 9)?,
        );
        let fields = Fields::from(vec![
            Field::new("d", small_neg.data_type().clone(), false),
            Field::new("w", wide.data_type().clone(), false),
        ]);
        let structs = StructArray::try_new(fields, vec![small_neg, wide], None)?;
        let out =
            array_to_json_strings(&(Arc::new(structs) as ArrayRef), &ToJsonOptions::default())?;
        let out_str = out.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
            datafusion_common::DataFusionError::Internal("expected StringArray".into())
        })?;

        assert_eq!(out_str.value(0), r#"{"d":-0.50,"w":12.500000000}"#);
        assert_eq!(
            out_str.value(1),
            r#"{"d":-0.05,"w":12345678901234567890.123456789}"#
        );
        assert_eq!(
            out_str.value(2),
            r#"{"d":0.00,"w":-12345678901234567890.123456789}"#
        );
        assert_eq!(out_str.value(3), r#"{"d":1.00,"w":-0.000000001}"#);
        assert_eq!(out_str.value(4), r#"{"d":-1.50,"w":0.000000000}"#);
        Ok(())
    }

    #[test]
    fn format_decimal_handles_zero_and_negative_scale() -> Result<()> {
        assert_eq!(format_decimal(-5, 0), "-5");
        assert_eq!(format_decimal(42, 0), "42");
        assert_eq!(format_decimal(5, -2), "500");
        assert_eq!(format_decimal(-5, -2), "-500");
        assert_eq!(format_decimal(0, -2), "0");
        assert_eq!(
            format_decimal(-1, 38),
            "-0.00000000000000000000000000000000000001"
        );
        let neg_scale =
            Arc::new(Decimal128Array::from(vec![5_i128, -5]).with_precision_and_scale(10, -2)?);
        let fields = Fields::from(vec![Field::new("n", neg_scale.data_type().clone(), false)]);
        let structs = StructArray::try_new(fields, vec![neg_scale], None)?;
        let out =
            array_to_json_strings(&(Arc::new(structs) as ArrayRef), &ToJsonOptions::default())?;
        let out_str = out.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
            datafusion_common::DataFusionError::Internal("expected StringArray".into())
        })?;
        assert_eq!(out_str.value(0), r#"{"n":500}"#);
        assert_eq!(out_str.value(1), r#"{"n":-500}"#);
        Ok(())
    }
}
