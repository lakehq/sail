// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Date64Array,
    FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array, Int32Array,
    Int64Array, LargeBinaryArray, LargeListArray, LargeListViewArray, LargeStringArray, ListArray,
    ListViewArray, MapArray, StringArray, StringBuilder, StringViewArray, StructArray,
    Time32MillisecondArray, Time32SecondArray, Time64MicrosecondArray, Time64NanosecondArray,
    UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use datafusion::arrow::datatypes::{
    DataType, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, Field, FieldRef,
    Float16Type, TimeUnit, TimestampMicrosecondType, TimestampMillisecondType,
    TimestampNanosecondType, TimestampSecondType, i256,
};
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, exec_err, internal_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};
use datafusion_functions::utils::make_scalar_function;
use sail_common::datetime::timezone::{SparkTimeZone, UtcSpan};
use serde::ser::{Serialize, SerializeMap, Serializer};
use serde_json::value::RawValue;

use crate::scalar::datetime::convert_tz::unpack_if_encoded;
use crate::scalar::datetime::utils::format::DateTimeFormat;
use crate::scalar::datetime::utils::structured::{
    DATE_FORMAT_DEFAULT, StructuredDateFormat, StructuredTimestampNtzFormat,
    WRITE_TIMESTAMP_LTZ_DEFAULT, WRITE_TIMESTAMP_NTZ_DEFAULT, extract_map_row0_entries,
    format_structured_date32_checked, format_structured_date64_checked,
    format_structured_interval_or_duration, format_structured_time32, format_structured_time64,
    format_structured_timestamp_ltz_with_span, format_structured_timestamp_ntz, is_logical_null,
    short_circuit_empty_or_null_first_arg,
};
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
    timezone_id: Arc<str>,
    timezone: SparkTimeZone,
    timestamp_format: DateTimeFormat,
    timestamp_ntz_format: StructuredTimestampNtzFormat,
    date_format: StructuredDateFormat,
    time_format: Option<DateTimeFormat>,
    sort_keys: bool,
}

impl ToJsonOptions {
    pub const TIMESTAMP_FORMAT_OPTION: &'static str = "timestampFormat";
    pub const TIMESTAMP_NTZ_FORMAT_OPTION: &'static str = "timestampNTZFormat";
    pub const DATE_FORMAT_OPTION: &'static str = "dateFormat";
    pub const TIME_FORMAT_OPTION: &'static str = "timeFormat";
    pub const SORT_KEYS_OPTION: &'static str = "sortKeys";

    fn try_default(session_timezone: &Arc<str>) -> Result<Self> {
        let timezone = SparkTimeZone::parse(session_timezone.as_ref())
            .map_err(|e| exec_datafusion_err!("{e}"))?;
        Ok(Self {
            timezone_id: Arc::clone(session_timezone),
            timezone,
            timestamp_format: DateTimeFormat::for_formatting(WRITE_TIMESTAMP_LTZ_DEFAULT)?,
            timestamp_ntz_format: StructuredTimestampNtzFormat::for_formatting(
                WRITE_TIMESTAMP_NTZ_DEFAULT,
            )?,
            date_format: StructuredDateFormat::for_formatting(DATE_FORMAT_DEFAULT)?,
            time_format: None,
            sort_keys: false,
        })
    }

    /// Build ToJsonOptions from a DataFusion MapArray of key-value pairs (sliced row 0, last-key-wins).
    fn from_map(map: &MapArray, session_timezone: &Arc<str>) -> Result<Self> {
        let mut options_map: BTreeMap<String, String> = BTreeMap::new();
        if let Some(entries) = extract_map_row0_entries(map)? {
            for (k, v) in entries {
                if let (Some(key), Some(val)) = (k, v) {
                    options_map.insert(key.to_ascii_lowercase(), val);
                }
            }
        }
        let find = |key: &str| {
            options_map
                .get(&key.to_ascii_lowercase())
                .map(String::as_str)
        };

        let timezone_id: Arc<str> =
            find("timeZone").map_or_else(|| Arc::clone(session_timezone), Arc::from);
        let timezone =
            SparkTimeZone::parse(timezone_id.as_ref()).map_err(|e| exec_datafusion_err!("{e}"))?;
        let timestamp_format = DateTimeFormat::for_formatting(
            find(Self::TIMESTAMP_FORMAT_OPTION).unwrap_or(WRITE_TIMESTAMP_LTZ_DEFAULT),
        )?;
        let timestamp_ntz_format = StructuredTimestampNtzFormat::for_formatting(
            find(Self::TIMESTAMP_NTZ_FORMAT_OPTION).unwrap_or(WRITE_TIMESTAMP_NTZ_DEFAULT),
        )?;
        let date_format = StructuredDateFormat::for_formatting(
            find(Self::DATE_FORMAT_OPTION).unwrap_or(DATE_FORMAT_DEFAULT),
        )?;
        let time_format = find(Self::TIME_FORMAT_OPTION)
            .map(DateTimeFormat::for_time_formatting)
            .transpose()?;
        let sort_keys = find(Self::SORT_KEYS_OPTION)
            .map(parse_boolean_option)
            .transpose()?
            .unwrap_or(false);

        Ok(Self {
            timezone_id,
            timezone,
            timestamp_format,
            timestamp_ntz_format,
            date_format,
            time_format,
            sort_keys,
        })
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
        "to_json"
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
        if !(1..=2).contains(&args.args.len()) {
            return Err(datafusion_common::DataFusionError::Plan(
                "to_json requires 1 or 2 arguments".to_string(),
            ));
        }
        if let Some(opts_field) = args.arg_fields.get(1) {
            let unwrapped_opts = unwrap_encoded_field(opts_field);
            if !matches!(
                unwrapped_opts.data_type(),
                DataType::Map(_, _) | DataType::Null
            ) {
                return Err(datafusion_common::DataFusionError::Plan(
                    "[INVALID_OPTIONS.NON_MAP_FUNCTION] Invalid options: Must use the `map()` function for options.".to_string(),
                ));
            }
        }
        if let Some(out) = short_circuit_empty_or_null_first_arg(
            &args.args,
            args.number_rows,
            args.return_field.data_type(),
        )? {
            return Ok(out);
        }
        let unwrapped_top_field = args.arg_fields.first().map(|f| unwrap_encoded_field(f));
        if let Some(unwrapped_field) = unwrapped_top_field.as_ref()
            && matches!(unwrapped_field.data_type(), DataType::Struct(_))
            && crate::scalar::variant::utils::helper::try_field_as_variant_array(unwrapped_field)
                .is_ok()
            && let Some(first_arg) = args.args.first()
        {
            let options = if let Some(opts_arg) = args.args.get(1) {
                let opts_array = match opts_arg {
                    ColumnarValue::Array(arr) => Arc::clone(arr),
                    ColumnarValue::Scalar(s) => s.to_array_of_size(1)?,
                };
                let unpacked_opts = unpack_if_encoded(&opts_array)?;
                if unpacked_opts.data_type().is_null() {
                    ToJsonOptions::try_default(&self.session_timezone)?
                } else {
                    let map_array =
                        opt_downcast_arg!(&unpacked_opts, MapArray).ok_or_else(|| {
                            datafusion_common::DataFusionError::Plan(
                                "[INVALID_OPTIONS.NON_MAP_FUNCTION] Invalid options: Must use the `map()` function for options.".to_string(),
                            )
                        })?;
                    ToJsonOptions::from_map(map_array, &self.session_timezone)?
                }
            } else {
                ToJsonOptions::try_default(&self.session_timezone)?
            };
            let unpacked_first = match first_arg {
                ColumnarValue::Array(arr) => ColumnarValue::Array(unpack_if_encoded(arr)?),
                ColumnarValue::Scalar(s)
                    if matches!(
                        s.data_type(),
                        DataType::Dictionary(_, _) | DataType::RunEndEncoded(_, _)
                    ) =>
                {
                    let unpacked = unpack_if_encoded(&s.to_array_of_size(1)?)?;
                    ColumnarValue::Scalar(ScalarValue::try_from_array(&unpacked, 0)?)
                }
                ColumnarValue::Scalar(s) => ColumnarValue::Scalar(s.clone()),
            };
            let result = crate::scalar::variant::variant_to_json::variant_to_json_columnar(
                &unpacked_first,
                &options.timezone,
            )?;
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
            |arrays| to_json_inner(arrays, unwrapped_top_field.as_ref(), &self.session_timezone),
            vec![],
        )(&args.args)
    }
}

fn unwrap_encoded_field(field: &Field) -> Field {
    let mut current_dt = field.data_type();
    let mut metadata: HashMap<String, String> = field.metadata().clone().into();
    loop {
        match current_dt {
            DataType::Dictionary(_, value_type) => {
                current_dt = value_type.as_ref();
            }
            DataType::RunEndEncoded(_, values_field) => {
                for (k, v) in values_field.metadata() {
                    metadata.entry(k.clone()).or_insert_with(|| v.clone());
                }
                current_dt = values_field.data_type();
            }
            _ => break,
        }
    }
    Field::new(field.name(), current_dt.clone(), field.is_nullable()).with_metadata(metadata)
}

fn to_json_inner(
    args: &[ArrayRef],
    top_field: Option<&Field>,
    session_timezone: &Arc<str>,
) -> Result<ArrayRef> {
    let Some(first_arg) = args.first() else {
        return Err(datafusion_common::DataFusionError::Plan(
            "to_json requires 1 or 2 arguments".to_string(),
        ));
    };
    if args.len() > 2 {
        return Err(datafusion_common::DataFusionError::Plan(
            "to_json requires 1 or 2 arguments".to_string(),
        ));
    }

    let options = if let Some(opts_array) = args.get(1) {
        let unpacked_opts = unpack_if_encoded(opts_array)?;
        if unpacked_opts.data_type().is_null() {
            ToJsonOptions::try_default(session_timezone)?
        } else {
            let map_array = opt_downcast_arg!(&unpacked_opts, MapArray).ok_or_else(|| {
                datafusion_common::DataFusionError::Plan(
                    "[INVALID_OPTIONS.NON_MAP_FUNCTION] Invalid options: Must use the `map()` function for options.".to_string(),
                )
            })?;
            ToJsonOptions::from_map(map_array, session_timezone)?
        }
    } else {
        ToJsonOptions::try_default(session_timezone)?
    };

    let unpacked_first = unpack_if_encoded(first_arg)?;
    array_to_json_strings(&unpacked_first, top_field, &options)
}

fn array_to_json_strings(
    array: &ArrayRef,
    field: Option<&Field>,
    options: &ToJsonOptions,
) -> Result<ArrayRef> {
    let mut builder = StringBuilder::with_capacity(array.len(), array.get_buffer_memory_size());
    let mut cached_span: Option<UtcSpan> = None;

    for i in 0..array.len() {
        if is_logical_null(array.as_ref(), i) {
            builder.append_null();
        } else {
            let json_value = array_value_to_json(array, i, field, options, &mut cached_span)?;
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
    RawNumber(Box<RawValue>),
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
            if let Some(entry) = self.entries.get_mut(idx) {
                entry.1 = value;
            }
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
            JsonValue::RawNumber(raw) => raw.serialize(serializer),
            JsonValue::String(s) => serializer.serialize_str(s),
            JsonValue::Array(arr) => arr.serialize(serializer),
            JsonValue::Object(obj) => obj.serialize(serializer),
        }
    }
}

fn array_value_to_json(
    array: &ArrayRef,
    index: usize,
    field: Option<&Field>,
    options: &ToJsonOptions,
    cached_span: &mut Option<UtcSpan>,
) -> Result<JsonValue> {
    if is_logical_null(array.as_ref(), index) {
        return Ok(JsonValue::Null);
    }

    match array.data_type() {
        DataType::Dictionary(_, _) => {
            let sliced = array.slice(index, 1);
            let unpacked = unpack_if_encoded(&sliced)?;
            if is_logical_null(unpacked.as_ref(), 0) {
                Ok(JsonValue::Null)
            } else {
                array_value_to_json(&unpacked, 0, field, options, cached_span)
            }
        }
        DataType::RunEndEncoded(_, values_field) => {
            let sliced = array.slice(index, 1);
            let unpacked = unpack_if_encoded(&sliced)?;
            if is_logical_null(unpacked.as_ref(), 0) {
                Ok(JsonValue::Null)
            } else {
                let next_field = field
                    .filter(|f| !f.metadata().is_empty())
                    .or(Some(values_field.as_ref()));
                array_value_to_json(&unpacked, 0, next_field, options, cached_span)
            }
        }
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
        DataType::Float16 => {
            let arr = array
                .as_primitive_opt::<Float16Type>()
                .ok_or_else(|| exec_datafusion_err!("Failed to downcast to Float16Array"))?;
            Ok(number_from_f64(arr.value(index).to_f64()))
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
            Ok(JsonValue::String(format_structured_date32_checked(
                arr.value(index),
                &options.date_format,
            )?))
        }
        DataType::Date64 => {
            let arr = array
                .as_any()
                .downcast_ref::<Date64Array>()
                .ok_or_else(|| {
                    datafusion_common::DataFusionError::Internal(
                        "Failed to downcast to Date64Array".to_string(),
                    )
                })?;
            Ok(JsonValue::String(format_structured_date64_checked(
                arr.value(index),
                &options.date_format,
            )?))
        }
        DataType::Time32(TimeUnit::Second) => {
            let arr = array
                .as_any()
                .downcast_ref::<Time32SecondArray>()
                .ok_or_else(|| exec_datafusion_err!("Failed to downcast to Time32SecondArray"))?;
            Ok(JsonValue::String(format_structured_time32(
                arr.value(index),
                TimeUnit::Second,
                options.time_format.as_ref(),
            )?))
        }
        DataType::Time32(TimeUnit::Millisecond) => {
            let arr = array
                .as_any()
                .downcast_ref::<Time32MillisecondArray>()
                .ok_or_else(|| {
                    exec_datafusion_err!("Failed to downcast to Time32MillisecondArray")
                })?;
            Ok(JsonValue::String(format_structured_time32(
                arr.value(index),
                TimeUnit::Millisecond,
                options.time_format.as_ref(),
            )?))
        }
        DataType::Time64(TimeUnit::Microsecond) => {
            let arr = array
                .as_any()
                .downcast_ref::<Time64MicrosecondArray>()
                .ok_or_else(|| {
                    exec_datafusion_err!("Failed to downcast to Time64MicrosecondArray")
                })?;
            Ok(JsonValue::String(format_structured_time64(
                arr.value(index),
                TimeUnit::Microsecond,
                options.time_format.as_ref(),
            )?))
        }
        DataType::Time64(TimeUnit::Nanosecond) => {
            let arr = array
                .as_any()
                .downcast_ref::<Time64NanosecondArray>()
                .ok_or_else(|| {
                    exec_datafusion_err!("Failed to downcast to Time64NanosecondArray")
                })?;
            Ok(JsonValue::String(format_structured_time64(
                arr.value(index),
                TimeUnit::Nanosecond,
                options.time_format.as_ref(),
            )?))
        }
        DataType::Decimal32(_, scale) => {
            let arr = array
                .as_primitive_opt::<Decimal32Type>()
                .ok_or_else(|| exec_datafusion_err!("Failed to downcast to Decimal32Array"))?;
            decimal_to_json_number(i128::from(arr.value(index)), *scale)
        }
        DataType::Decimal64(_, scale) => {
            let arr = array
                .as_primitive_opt::<Decimal64Type>()
                .ok_or_else(|| exec_datafusion_err!("Failed to downcast to Decimal64Array"))?;
            decimal_to_json_number(i128::from(arr.value(index)), *scale)
        }
        DataType::Decimal128(_, scale) => {
            let arr = array
                .as_primitive_opt::<Decimal128Type>()
                .ok_or_else(|| exec_datafusion_err!("Failed to downcast to Decimal128Array"))?;
            decimal_to_json_number(arr.value(index), *scale)
        }
        DataType::Decimal256(_, scale) => {
            let arr = array
                .as_primitive_opt::<Decimal256Type>()
                .ok_or_else(|| exec_datafusion_err!("Failed to downcast to Decimal256Array"))?;
            decimal256_to_json_number(arr.value(index), *scale)
        }
        DataType::Timestamp(unit, tz) => {
            let value = match unit {
                TimeUnit::Second => array
                    .as_primitive_opt::<TimestampSecondType>()
                    .ok_or_else(|| exec_datafusion_err!("Expected TimestampSecondArray"))?
                    .value(index),
                TimeUnit::Millisecond => array
                    .as_primitive_opt::<TimestampMillisecondType>()
                    .ok_or_else(|| exec_datafusion_err!("Expected TimestampMillisecondArray"))?
                    .value(index),
                TimeUnit::Microsecond => array
                    .as_primitive_opt::<TimestampMicrosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("Expected TimestampMicrosecondArray"))?
                    .value(index),
                TimeUnit::Nanosecond => array
                    .as_primitive_opt::<TimestampNanosecondType>()
                    .ok_or_else(|| exec_datafusion_err!("Expected TimestampNanosecondArray"))?
                    .value(index),
            };
            let formatted = if tz.is_some() {
                format_structured_timestamp_ltz_with_span(
                    value,
                    *unit,
                    &options.timestamp_format,
                    options.timezone,
                    options.timezone_id.as_ref(),
                    cached_span,
                )?
            } else {
                format_structured_timestamp_ntz(value, *unit, &options.timestamp_ntz_format)?
            };
            Ok(JsonValue::String(formatted))
        }
        DataType::Duration(_) | DataType::Interval(_) => Ok(JsonValue::String(
            format_structured_interval_or_duration(array.as_ref(), index, field)?,
        )),
        DataType::Struct(_) => {
            let struct_array = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| {
                    datafusion_common::DataFusionError::Internal(
                        "Failed to downcast to StructArray".to_string(),
                    )
                })?;
            struct_to_json(struct_array, index, options, cached_span)
        }
        DataType::Binary => {
            downcast_and_convert!(array, index, BinaryArray, |v: &[u8]| JsonValue::String(
                BASE64_STANDARD.encode(v)
            ))
        }
        DataType::LargeBinary => {
            downcast_and_convert!(array, index, LargeBinaryArray, |v: &[u8]| {
                JsonValue::String(BASE64_STANDARD.encode(v))
            })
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
        DataType::List(elem_field) => {
            let list_array = array.as_any().downcast_ref::<ListArray>().ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(
                    "Failed to downcast to ListArray".to_string(),
                )
            })?;
            list_to_json(
                list_array,
                index,
                Some(elem_field.as_ref()),
                options,
                cached_span,
            )
        }
        DataType::ListView(elem_field) => {
            let values = array
                .as_any()
                .downcast_ref::<ListViewArray>()
                .ok_or_else(|| exec_datafusion_err!("Failed to downcast to ListViewArray"))?
                .value(index);
            array_elements_to_json(&values, Some(elem_field.as_ref()), options, cached_span)
        }
        DataType::LargeListView(elem_field) => {
            let values = array
                .as_any()
                .downcast_ref::<LargeListViewArray>()
                .ok_or_else(|| exec_datafusion_err!("Failed to downcast to LargeListViewArray"))?
                .value(index);
            array_elements_to_json(&values, Some(elem_field.as_ref()), options, cached_span)
        }
        DataType::FixedSizeList(elem_field, _) => {
            let values = array
                .as_any()
                .downcast_ref::<datafusion::arrow::array::FixedSizeListArray>()
                .ok_or_else(|| {
                    datafusion_common::DataFusionError::Internal(
                        "Failed to downcast to FixedSizeListArray".to_string(),
                    )
                })?
                .value(index);
            array_elements_to_json(&values, Some(elem_field.as_ref()), options, cached_span)
        }
        DataType::LargeList(elem_field) => {
            let list_array = array
                .as_any()
                .downcast_ref::<LargeListArray>()
                .ok_or_else(|| {
                    datafusion_common::DataFusionError::Internal(
                        "Failed to downcast to LargeListArray".to_string(),
                    )
                })?;
            array_elements_to_json(
                &list_array.value(index),
                Some(elem_field.as_ref()),
                options,
                cached_span,
            )
        }
        DataType::Map(_, _) => {
            let map_array = array.as_any().downcast_ref::<MapArray>().ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(
                    "Failed to downcast to MapArray".to_string(),
                )
            })?;
            map_to_json(map_array, index, options, cached_span)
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
    cached_span: &mut Option<UtcSpan>,
) -> Result<JsonValue> {
    let fields = struct_array.fields();
    let columns = struct_array.columns();
    let sorted_indices = if options.sort_keys {
        let mut indices = (0..fields.len()).collect::<Vec<_>>();
        indices.sort_by(|left, right| {
            let left_name = fields.get(*left).map_or("", |f| f.name().as_str());
            let right_name = fields.get(*right).map_or("", |f| f.name().as_str());
            compare_spark_json_keys(left_name, right_name)
        });
        Some(indices)
    } else {
        None
    };

    let mut map = JsonObject::new();
    for position in 0..fields.len() {
        let field_index = sorted_indices
            .as_ref()
            .and_then(|indices| indices.get(position).copied())
            .unwrap_or(position);
        let (Some(field), Some(column)) = (fields.get(field_index), columns.get(field_index))
        else {
            return exec_err!("struct field index out of bounds");
        };
        if !is_logical_null(column.as_ref(), row_index) {
            let value = array_value_to_json(
                column,
                row_index,
                Some(field.as_ref()),
                options,
                cached_span,
            )?;
            map.insert(field.name().clone(), value);
        }
    }

    Ok(JsonValue::Object(map))
}

fn array_elements_to_json(
    values: &ArrayRef,
    element_field: Option<&Field>,
    options: &ToJsonOptions,
    cached_span: &mut Option<UtcSpan>,
) -> Result<JsonValue> {
    let mut json_values = Vec::with_capacity(values.len());
    for i in 0..values.len() {
        json_values.push(array_value_to_json(
            values,
            i,
            element_field,
            options,
            cached_span,
        )?);
    }
    Ok(JsonValue::Array(json_values))
}

fn list_to_json(
    list_array: &ListArray,
    index: usize,
    element_field: Option<&Field>,
    options: &ToJsonOptions,
    cached_span: &mut Option<UtcSpan>,
) -> Result<JsonValue> {
    array_elements_to_json(
        &list_array.value(index),
        element_field,
        options,
        cached_span,
    )
}

fn map_to_json(
    map_array: &MapArray,
    index: usize,
    options: &ToJsonOptions,
    cached_span: &mut Option<UtcSpan>,
) -> Result<JsonValue> {
    let entries = map_array.value(index);
    let struct_array = entries
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| {
            datafusion_common::DataFusionError::Internal(
                "Map entries should be StructArray".to_string(),
            )
        })?;

    let fields = struct_array.fields();
    let key_field = fields.first().map(Arc::as_ref);
    let val_field = fields.get(1).map(Arc::as_ref);
    let keys = struct_array.column(0);
    let values = struct_array.column(1);

    let mut map = JsonObject::new();
    if options.sort_keys {
        let mut entries = (0..keys.len())
            .map(|index| {
                Ok((
                    map_key_to_string(keys, index, key_field, options, cached_span)?,
                    index,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        entries.sort_by(|(left, _), (right, _)| compare_spark_json_keys(left, right));
        for (key, index) in entries {
            insert_json_map_value(
                &mut map,
                key,
                values,
                index,
                val_field,
                options,
                cached_span,
            )?;
        }
    } else {
        for index in 0..keys.len() {
            let key = map_key_to_string(keys, index, key_field, options, cached_span)?;
            insert_json_map_value(
                &mut map,
                key,
                values,
                index,
                val_field,
                options,
                cached_span,
            )?;
        }
    }

    Ok(JsonValue::Object(map))
}

fn map_key_to_string(
    array: &ArrayRef,
    index: usize,
    field: Option<&Field>,
    options: &ToJsonOptions,
    cached_span: &mut Option<UtcSpan>,
) -> Result<String> {
    // For map keys, Spark serializes structs as arrays of values (without field names)
    // e.g., named_struct('a', 1) becomes [1] instead of {"a":1}
    match map_key_to_json(array, index, field, options, cached_span)? {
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
    field: Option<&Field>,
    options: &ToJsonOptions,
    cached_span: &mut Option<UtcSpan>,
) -> Result<()> {
    let value = array_value_to_json(values, index, field, options, cached_span)?;
    map.insert(key, value);
    Ok(())
}

// Spark orders JSON keys with Java String ordering, which compares UTF-16 code units.
fn compare_spark_json_keys(left: &str, right: &str) -> Ordering {
    left.encode_utf16().cmp(right.encode_utf16())
}

/// Converts a map key to JSON. For struct keys, Spark serializes them as arrays
/// of values (without field names) rather than as objects.
fn map_key_to_json(
    array: &ArrayRef,
    index: usize,
    field: Option<&Field>,
    options: &ToJsonOptions,
    cached_span: &mut Option<UtcSpan>,
) -> Result<JsonValue> {
    if is_logical_null(array.as_ref(), index) {
        return Ok(JsonValue::Null);
    }

    match array.data_type() {
        DataType::Dictionary(_, _) => {
            let unpacked = unpack_if_encoded(&array.slice(index, 1))?;
            return map_key_to_json(&unpacked, 0, field, options, cached_span);
        }
        DataType::RunEndEncoded(_, values_field) => {
            let unpacked = unpack_if_encoded(&array.slice(index, 1))?;
            let next_field = field
                .filter(|f| !f.metadata().is_empty())
                .or(Some(values_field.as_ref()));
            return map_key_to_json(&unpacked, 0, next_field, options, cached_span);
        }
        _ => {}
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
        return struct_to_values_array(struct_array, index, options, cached_span);
    }

    // For other types, use normal conversion
    array_value_to_json(array, index, field, options, cached_span)
}

/// Converts a struct to a JSON array of its values (without field names).
/// This is used for map keys where Spark expects [value1, value2, ...] format.
fn struct_to_values_array(
    struct_array: &StructArray,
    index: usize,
    options: &ToJsonOptions,
    cached_span: &mut Option<UtcSpan>,
) -> Result<JsonValue> {
    let fields = struct_array.fields();
    let columns = struct_array.columns();
    let mut json_values = Vec::with_capacity(columns.len());

    for (field, column) in fields.iter().zip(columns.iter()) {
        let value = array_value_to_json(column, index, Some(field.as_ref()), options, cached_span)?;
        json_values.push(value);
    }

    Ok(JsonValue::Array(json_values))
}

/// Formats a DECIMAL value using Java `BigDecimal.toString()` rules (matching Spark's
/// `JacksonGenerator`): plain fixed-point notation when `scale >= 0` and the adjusted
/// exponent `(digits.len() - 1) - scale >= -6`; scientific notation (`E`) otherwise
/// (including negative scales, which always use `E+`).
fn format_decimal_digits(sign: &str, digits: &str, scale: i8) -> String {
    let adjusted = (digits.len() as i64 - 1) - i64::from(scale);

    if scale >= 0 && adjusted >= -6 {
        if scale == 0 {
            return format!("{sign}{digits}");
        }
        let scale = scale as usize;
        if let Some(zeros) = scale.checked_sub(digits.len()) {
            format!("{sign}0.{}{digits}", "0".repeat(zeros))
        } else {
            let split = digits.len().saturating_sub(scale);
            let (int_part, frac_part) = digits.split_at_checked(split).unwrap_or((digits, ""));
            format!("{sign}{int_part}.{frac_part}")
        }
    } else {
        let exp_sign = if adjusted >= 0 { "+" } else { "" };
        if digits.len() <= 1 {
            format!("{sign}{digits}E{exp_sign}{adjusted}")
        } else {
            let (first, rest) = digits.split_at_checked(1).unwrap_or((digits, ""));
            format!("{sign}{first}.{rest}E{exp_sign}{adjusted}")
        }
    }
}

fn format_decimal(value: i128, scale: i8) -> String {
    let sign = if value < 0 { "-" } else { "" };
    let digits = value.unsigned_abs().to_string();
    format_decimal_digits(sign, &digits, scale)
}

fn decimal_to_json_number(value: i128, scale: i8) -> Result<JsonValue> {
    let decimal_str = format_decimal(value, scale);
    let raw = RawValue::from_string(decimal_str)
        .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
    Ok(JsonValue::RawNumber(raw))
}

fn decimal256_to_json_number(value: i256, scale: i8) -> Result<JsonValue> {
    let raw_str = value.to_string();
    let (sign, digits) = match raw_str.strip_prefix('-') {
        Some(d) => ("-", d),
        None => ("", raw_str.as_str()),
    };
    let decimal_str = format_decimal_digits(sign, digits, scale);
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

#[cfg(test)]
mod tests {
    use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
    use datafusion::arrow::datatypes::Fields;
    use sail_common::spec::{
        SAIL_MAP_FIELD_NAME, SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME,
    };

    use super::*;

    impl Default for ToJsonOptions {
        #[expect(clippy::expect_used)]
        fn default() -> Self {
            Self::try_default(&Arc::from("UTC")).expect("default ToJsonOptions should be valid")
        }
    }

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

        let default_json = struct_to_json(&outer, 0, &ToJsonOptions::default(), &mut None)?;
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
            &mut None,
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

        let default_json = map_to_json(&outer, 0, &ToJsonOptions::default(), &mut None)?;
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
            &mut None,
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
            let val = struct_to_json(&struct_arr, i, &ToJsonOptions::default(), &mut None)?;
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
            json_string(&struct_to_json(
                &wide_struct,
                0,
                &ToJsonOptions::default(),
                &mut None
            )?)?,
            r#"{"d":12.500000000,"e":1.00}"#
        );
        assert_eq!(
            json_string(&struct_to_json(
                &wide_struct,
                1,
                &ToJsonOptions::default(),
                &mut None
            )?)?,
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
            json_string(&map_to_json(
                &map_arr,
                0,
                &ToJsonOptions::default(),
                &mut None
            )?)?,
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
            let val = struct_to_json(&sci_struct, i, &ToJsonOptions::default(), &mut None)?;
            assert_eq!(json_string(&val)?, *exp);
        }
        Ok(())
    }
}
