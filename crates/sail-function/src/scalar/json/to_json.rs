// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::collections::HashMap;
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
    DataType, Field, FieldRef, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::{Result, ScalarValue, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use datafusion_functions::utils::make_scalar_function;
use parquet_variant_compute::VariantArray;
use sail_common::spec::{SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME};
use sail_common_datafusion::utils::datetime::SparkZone;
use sail_common_datafusion::variant::is_marked_variant_storage_type;
use serde::ser::{Serialize, SerializeMap, Serializer};
use serde_json::value::RawValue;

use crate::scalar::datetime::utils::format::DateTimeFormat;
use crate::scalar::variant::variant_get::write_variant_json;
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
    ignore_null_fields: bool,
}

impl ToJsonOptions {
    pub const TIMESTAMP_FORMAT_OPTION: &'static str = "timestampFormat";
    pub const DATE_FORMAT_OPTION: &'static str = "dateFormat";
    pub const SORT_KEYS_OPTION: &'static str = "sortKeys";
    pub const IGNORE_NULL_FIELDS_OPTION: &'static str = "ignoreNullFields";
    // Default ISO 8601 format with timezone offset (not Z)
    // Using Java DateTimeFormatter patterns
    pub const TIMESTAMP_FORMAT_DEFAULT: &'static str = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX";
    pub const TIMESTAMP_NTZ_FORMAT_DEFAULT: &'static str = "yyyy-MM-dd'T'HH:mm:ss.SSS";
    pub const DATE_FORMAT_DEFAULT: &'static str = "yyyy-MM-dd";

    /// Build ToJsonOptions from a DataFusion MapArray of key-value pairs.
    fn from_map(
        map: &MapArray,
        session_timezone: &Arc<str>,
        default_ignore_null_fields: bool,
    ) -> Result<Self> {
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
        let ignore_null_fields = find_key_value(map, Self::IGNORE_NULL_FIELDS_OPTION)
            .as_deref()
            .map(parse_boolean_option)
            .transpose()?
            .unwrap_or(default_ignore_null_fields);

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
            ignore_null_fields,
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
            ignore_null_fields: true,
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ToJson {
    session_timezone: Arc<str>,
    ignore_null_fields: bool,
    signature: Signature,
    aliases: [String; 1],
}

impl ToJson {
    pub fn session_timezone(&self) -> &str {
        &self.session_timezone
    }

    pub fn ignore_null_fields(&self) -> bool {
        self.ignore_null_fields
    }

    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone,
            ignore_null_fields: true,
            signature: Signature::new(
                TypeSignature::OneOf(vec![TypeSignature::Any(1), TypeSignature::Any(2)]),
                Volatility::Immutable,
            ),
            aliases: ["to_json".to_string()],
        }
    }

    pub fn with_ignore_null_fields(mut self, ignore_null_fields: bool) -> Self {
        self.ignore_null_fields = ignore_null_fields;
        self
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
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name(), DataType::Utf8, true)))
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
            |arrays| to_json_inner(arrays, &self.session_timezone, self.ignore_null_fields),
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
fn to_json_inner(
    args: &[ArrayRef],
    session_timezone: &Arc<str>,
    default_ignore_null_fields: bool,
) -> Result<ArrayRef> {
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
        ToJsonOptions::from_map(map_array, session_timezone, default_ignore_null_fields)?
    } else {
        ToJsonOptions {
            timezone: Arc::clone(session_timezone),
            ignore_null_fields: default_ignore_null_fields,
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

/// Internal JSON representation used by `to_json` so exact numeric tokens such as
/// `DECIMAL` can be serialized verbatim via [`RawValue`] without lossy `f64` conversion.
enum JsonValue {
    Null,
    Bool(bool),
    Number(serde_json::Number),
    Raw(Box<RawValue>),
    String(String),
    Array(Vec<JsonValue>),
    Object(JsonObject),
}

#[derive(Default)]
struct JsonObject {
    entries: Vec<(String, JsonValue)>,
    indices: HashMap<String, usize>,
}

impl JsonObject {
    fn new() -> Self {
        Self::default()
    }

    fn insert(&mut self, key: String, value: JsonValue) {
        if let Some(&idx) = self.indices.get(&key) {
            self.entries[idx].1 = value;
        } else {
            let idx = self.entries.len();
            self.indices.insert(key.clone(), idx);
            self.entries.push((key, value));
        }
    }
}

impl Serialize for JsonObject {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.entries.len()))?;
        for (k, v) in &self.entries {
            map.serialize_entry(k, v)?;
        }
        map.end()
    }
}

impl Serialize for JsonValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            JsonValue::Null => serializer.serialize_unit(),
            JsonValue::Bool(v) => serializer.serialize_bool(*v),
            JsonValue::Number(n) => n.serialize(serializer),
            JsonValue::Raw(raw) => raw.serialize(serializer),
            JsonValue::String(s) => serializer.serialize_str(s),
            JsonValue::Array(arr) => arr.serialize(serializer),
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
        // Nested Variants must preserve JSON null and exact numeric tokens.
        // Their binary storage fields are not user-visible struct members.
        DataType::Struct(_) if is_marked_variant_storage_type(array.data_type()) => {
            let values = VariantArray::try_new(array.as_ref())?;
            let mut json = Vec::new();
            write_variant_json(
                values.try_value(index)?,
                &SparkZone::parse(&options.timezone)?,
                &mut json,
            )?;
            let raw = serde_json::from_slice(&json)
                .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
            Ok(JsonValue::Raw(raw))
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
        let is_null = column.data_type() == &DataType::Null || column.is_null(row_index);
        if !is_null || !options.ignore_null_fields {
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

pub fn format_date(days: i32, format: &DateTimeFormat) -> String {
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

/// Formats a DECIMAL value using Java `BigDecimal.toString()` rules (matching Spark's
/// `JacksonGenerator`): plain fixed-point notation when `scale >= 0` and the adjusted
/// exponent `(digits.len() - 1) - scale >= -6`; scientific notation (`E`) otherwise
/// (including negative scales, which always use `E+`).
fn format_decimal(value: i128, scale: i8) -> String {
    let sign = if value < 0 { "-" } else { "" };
    let digits = value.unsigned_abs().to_string();
    let adjusted = (digits.len() as i64 - 1) - i64::from(scale);

    if scale >= 0 && adjusted >= -6 {
        if scale == 0 {
            return format!("{sign}{digits}");
        }
        let scale = scale as usize;
        if digits.len() <= scale {
            format!("{sign}0.{}{digits}", "0".repeat(scale - digits.len()))
        } else {
            let split = digits.len() - scale;
            format!("{sign}{}.{}", &digits[..split], &digits[split..])
        }
    } else {
        let exp_sign = if adjusted >= 0 { "+" } else { "" };
        if digits.len() == 1 {
            format!("{sign}{digits}E{exp_sign}{adjusted}")
        } else {
            format!(
                "{sign}{}.{}E{exp_sign}{adjusted}",
                &digits[..1],
                &digits[1..]
            )
        }
    }
}

fn decimal_to_json_number(value: i128, scale: i8) -> Result<JsonValue> {
    let decimal_str = format_decimal(value, scale);
    let raw = RawValue::from_string(decimal_str)
        .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
    Ok(JsonValue::Raw(raw))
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
    use datafusion::arrow::datatypes::Fields;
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
            &ToJsonOptions::from_map(&option_map, &Arc::from("UTC"), true)?,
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
    fn format_decimal_preserves_sign_scale_and_precision() {
        assert_eq!(format_decimal(-50, 2), "-0.50");
        assert_eq!(format_decimal(-5, 2), "-0.05");
        assert_eq!(format_decimal(-150, 2), "-1.50");
        assert_eq!(format_decimal(5, 2), "0.05");
        assert_eq!(format_decimal(0, 2), "0.00");
        assert_eq!(format_decimal(100, 2), "1.00");
        assert_eq!(format_decimal(12_500_000_000, 9), "12.500000000");
        assert_eq!(
            format_decimal(12_345_678_901_234_567_890_123_456_789_i128, 9),
            "12345678901234567890.123456789"
        );
        assert_eq!(format_decimal(-42, 0), "-42");
        assert_eq!(format_decimal(0, 0), "0");
        // Boundary around adjusted exponent = -6 (Java BigDecimal.toString() rule)
        assert_eq!(format_decimal(0, 6), "0.000000");
        assert_eq!(format_decimal(0, 7), "0E-7");
        assert_eq!(format_decimal(0, 9), "0E-9");
        assert_eq!(format_decimal(1, 6), "0.000001");
        assert_eq!(format_decimal(1, 7), "1E-7");
        assert_eq!(format_decimal(1, 9), "1E-9");
        assert_eq!(format_decimal(-1, 9), "-1E-9");
        assert_eq!(format_decimal(123, 8), "0.00000123");
        assert_eq!(format_decimal(10, 8), "1.0E-7");
        assert_eq!(format_decimal(123, 9), "1.23E-7");
        assert_eq!(format_decimal(-123, 9), "-1.23E-7");
        assert_eq!(format_decimal(1, 38), "1E-38");
        // Negative scale uses scientific notation with E+
        assert_eq!(format_decimal(5, -2), "5E+2");
        assert_eq!(format_decimal(-5, -2), "-5E+2");
        assert_eq!(format_decimal(123, -2), "1.23E+4");
        assert_eq!(format_decimal(0, -2), "0E+2");
        assert_eq!(
            format_decimal(i128::MAX, 38),
            "1.70141183460469231731687303715884105727"
        );
        assert_eq!(
            format_decimal(i128::MIN, 38),
            "-1.70141183460469231731687303715884105728"
        );
    }

    #[test]
    fn to_json_preserves_exact_decimal_in_structs_arrays_and_maps() -> Result<()> {
        use datafusion::arrow::array::Decimal128Array;

        let d_col = Arc::new(
            Decimal128Array::from(vec![Some(-50), Some(-150), Some(5), Some(0)])
                .with_precision_and_scale(10, 2)?,
        );
        let struct_arr = StructArray::try_new(
            Fields::from(vec![Field::new("d", d_col.data_type().clone(), true)]),
            vec![d_col as ArrayRef],
            None,
        )?;
        let expected = [
            r#"{"d":-0.50}"#,
            r#"{"d":-1.50}"#,
            r#"{"d":0.05}"#,
            r#"{"d":0.00}"#,
        ];
        for (i, exp) in expected.iter().enumerate() {
            let val = struct_to_json(&struct_arr, i, &ToJsonOptions::default())?;
            assert_eq!(json_string(&val)?, *exp);
        }

        // High-precision DECIMAL(38, 9) and trailing zeros in DECIMAL(10, 2)
        let big_col = Arc::new(
            Decimal128Array::from(vec![
                Some(12_500_000_000_i128),
                Some(12_345_678_901_234_567_890_123_456_789_i128),
            ])
            .with_precision_and_scale(38, 9)?,
        );
        let small_col = Arc::new(
            Decimal128Array::from(vec![Some(100_i128), Some(-50_i128)])
                .with_precision_and_scale(10, 2)?,
        );
        let wide_struct = StructArray::try_new(
            Fields::from(vec![
                Field::new("d", big_col.data_type().clone(), true),
                Field::new("e", small_col.data_type().clone(), true),
            ]),
            vec![big_col as ArrayRef, small_col as ArrayRef],
            None,
        )?;
        assert_eq!(
            json_string(&struct_to_json(&wide_struct, 0, &ToJsonOptions::default())?)?,
            r#"{"d":12.500000000,"e":1.00}"#
        );
        assert_eq!(
            json_string(&struct_to_json(&wide_struct, 1, &ToJsonOptions::default())?)?,
            r#"{"d":12345678901234567890.123456789,"e":-0.50}"#
        );

        // Decimal map key and value
        let map_arr = make_map_array(
            Arc::new(Decimal128Array::from(vec![Some(-50_i128)]).with_precision_and_scale(10, 2)?),
            Arc::new(
                Decimal128Array::from(vec![Some(12_500_000_000_i128)])
                    .with_precision_and_scale(38, 9)?,
            ),
            vec![0, 1],
        )?;
        assert_eq!(
            json_string(&map_to_json(&map_arr, 0, &ToJsonOptions::default())?)?,
            r#"{"-0.50":12.500000000}"#
        );

        // Small decimals requiring Java BigDecimal scientific notation
        let sci_col = Arc::new(
            Decimal128Array::from(vec![Some(0_i128), Some(1_i128), Some(-123_i128)])
                .with_precision_and_scale(10, 9)?,
        );
        let sci_struct = StructArray::try_new(
            Fields::from(vec![Field::new("d", sci_col.data_type().clone(), true)]),
            vec![sci_col as ArrayRef],
            None,
        )?;
        let sci_expected = [r#"{"d":0E-9}"#, r#"{"d":1E-9}"#, r#"{"d":-1.23E-7}"#];
        for (i, exp) in sci_expected.iter().enumerate() {
            let val = struct_to_json(&sci_struct, i, &ToJsonOptions::default())?;
            assert_eq!(json_string(&val)?, *exp);
        }
        Ok(())
    }

    #[test]
    fn ignore_null_fields_honors_option_and_session_default() -> Result<()> {
        use datafusion::arrow::array::NullArray;
        use datafusion::arrow::buffer::NullBuffer;

        let inner_fields = Fields::from(vec![
            Field::new("x", DataType::Int32, true),
            Field::new("y", DataType::Utf8, true),
        ]);
        let inner = StructArray::try_new(
            inner_fields.clone(),
            vec![
                Arc::new(Int32Array::from(vec![Some(10)])),
                Arc::new(StringArray::from(vec![None::<&str>])),
            ],
            None,
        )?;
        // A null nested struct whose child arrays still hold non-null backing values.
        let null_inner = StructArray::try_new(
            inner_fields,
            vec![
                Arc::new(Int32Array::from(vec![Some(99)])),
                Arc::new(StringArray::from(vec![Some("garbage")])),
            ],
            Some(NullBuffer::from(vec![false])),
        )?;
        let outer_fields = Fields::from(vec![
            Field::new("a", DataType::Int32, false),
            Field::new("b", DataType::Utf8, true),
            Field::new("c", DataType::Null, true),
            Field::new("nested", inner.data_type().clone(), false),
            Field::new("null_nested", null_inner.data_type().clone(), true),
        ]);
        let outer = Arc::new(StructArray::try_new(
            outer_fields,
            vec![
                Arc::new(Int32Array::from(vec![1])),
                Arc::new(StringArray::from(vec![None::<&str>])),
                Arc::new(NullArray::new(1)),
                Arc::new(inner),
                Arc::new(null_inner),
            ],
            None,
        )?) as ArrayRef;
        let tz: Arc<str> = Arc::from("UTC");

        // 1. Session default true -> omits both typed and untyped nulls recursively
        let res = to_json_inner(std::slice::from_ref(&outer), &tz, true)?;
        assert_eq!(
            res.as_string::<i32>().value(0),
            r#"{"a":1,"nested":{"x":10}}"#
        );

        // 2. Session default false -> retains typed, untyped, and null nested struct fields
        let res = to_json_inner(std::slice::from_ref(&outer), &tz, false)?;
        assert_eq!(
            res.as_string::<i32>().value(0),
            r#"{"a":1,"b":null,"c":null,"nested":{"x":10,"y":null},"null_nested":null}"#
        );

        // 3. Per-call option ignoreNullFields=false overrides session default true
        let opts_false = Arc::new(make_map_array(
            Arc::new(StringArray::from(vec!["ignoreNullFields"])),
            Arc::new(StringArray::from(vec!["false"])),
            vec![0, 1],
        )?) as ArrayRef;
        let res = to_json_inner(&[Arc::clone(&outer), opts_false], &tz, true)?;
        assert_eq!(
            res.as_string::<i32>().value(0),
            r#"{"a":1,"b":null,"c":null,"nested":{"x":10,"y":null},"null_nested":null}"#
        );

        // 4. Per-call option ignoreNullFields=true (case-insensitive) overrides session default false
        let opts_true = Arc::new(make_map_array(
            Arc::new(StringArray::from(vec!["IGNORENULLFIELDS"])),
            Arc::new(StringArray::from(vec!["TRUE"])),
            vec![0, 1],
        )?) as ArrayRef;
        let res = to_json_inner(&[Arc::clone(&outer), opts_true], &tz, false)?;
        assert_eq!(
            res.as_string::<i32>().value(0),
            r#"{"a":1,"nested":{"x":10}}"#
        );

        // 5. Invalid boolean option value returns an error
        let opts_bad = Arc::new(make_map_array(
            Arc::new(StringArray::from(vec!["ignoreNullFields"])),
            Arc::new(StringArray::from(vec!["invalid"])),
            vec![0, 1],
        )?) as ArrayRef;
        assert!(to_json_inner(&[outer, opts_bad], &tz, true).is_err());

        Ok(())
    }
}
