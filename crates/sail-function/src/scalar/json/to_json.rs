// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;

use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BinaryViewArray, BooleanArray, FixedSizeBinaryArray,
    Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, LargeBinaryArray,
    LargeStringArray, MapArray, StringArray, StringBuilder, StringViewArray, StructArray,
    UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use datafusion::arrow::datatypes::{
    DataType, Decimal32Type, Decimal64Type, Decimal128Type, Decimal256Type, Field, FieldRef,
    Float16Type, i256,
};
use datafusion_common::config::ConfigOptions;
use datafusion_common::{
    Result, ScalarValue, exec_datafusion_err, exec_err, internal_err, plan_err,
};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use sail_common::spec::SparkIntervalMetadata;
use sail_common_datafusion::data_type::unwrap_encoded_field;
use sail_common_datafusion::formatter::write_interval_cell;
use serde::ser::{Serialize, SerializeMap, Serializer};
use serde_json::value::RawValue;

use crate::scalar::utils::structured::{
    NullEntryPolicy, PinnedTimeZone, ResolvedWriteTemporalOptions, StructuredOptionsMap,
    StructuredTemporalOptions, coerce_string_options_map, interval_metadata_for_field,
    resolve_encoded_cell, short_circuit_first_arg_empty_or_null, write_temporal_value,
};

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

#[derive(Debug)]
struct ToJsonOptions {
    temporal: ResolvedWriteTemporalOptions,
    sort_keys: bool,
    ignore_null_fields: bool,
}

impl ToJsonOptions {
    const SORT_KEYS_OPTION: &'static str = "sortKeys";
    const IGNORE_NULL_FIELDS_OPTION: &'static str = "ignoreNullFields";

    fn from_columnar(
        opts_arg: Option<&ColumnarValue>,
        session_timezone: &PinnedTimeZone,
        config: &ConfigOptions,
        default_ignore_null_fields: bool,
    ) -> Result<Self> {
        let Some(opts_col) = opts_arg else {
            return Ok(Self {
                temporal: StructuredTemporalOptions::new(session_timezone, config)?
                    .into_write_options()?,
                sort_keys: false,
                ignore_null_fields: default_ignore_null_fields,
            });
        };
        let opts_map = StructuredOptionsMap::parse_columnar(
            opts_col,
            NullEntryPolicy::IgnoreNullKeysAllowNullValues,
            "to_json",
        )?;
        let temporal =
            StructuredTemporalOptions::from_options_map(session_timezone, config, &opts_map, true)?
                .into_write_options()?;
        let sort_keys = opts_map.get_bool(Self::SORT_KEYS_OPTION, false)?;
        let ignore_null_fields =
            opts_map.get_bool(Self::IGNORE_NULL_FIELDS_OPTION, default_ignore_null_fields)?;
        Ok(Self {
            temporal,
            sort_keys,
            ignore_null_fields,
        })
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ToJson {
    session_timezone: PinnedTimeZone,
    ignore_null_fields: bool,
    signature: Signature,
    aliases: [String; 1],
}

impl ToJson {
    pub fn session_timezone(&self) -> &str {
        self.session_timezone.as_str()
    }

    pub fn ignore_null_fields(&self) -> bool {
        self.ignore_null_fields
    }

    pub fn new(session_timezone: Arc<str>) -> Self {
        Self {
            session_timezone: PinnedTimeZone::new(session_timezone),
            ignore_null_fields: true,
            signature: Signature::user_defined(Volatility::Immutable),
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

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [first] => Ok(vec![first.clone()]),
            [first, opts] => Ok(vec![
                first.clone(),
                coerce_string_options_map(opts, self.name())?,
            ]),
            _ => plan_err!("to_json requires 1 or 2 arguments, got {}", arg_types.len()),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if !(1..=2).contains(&args.args.len()) {
            return plan_err!("to_json requires 1 or 2 arguments");
        }
        if let Some(opts_field) = args.arg_fields.get(1) {
            coerce_string_options_map(opts_field.data_type(), self.name())?;
        }

        let dt = args.return_field.data_type();
        if let Some(short) =
            short_circuit_first_arg_empty_or_null(&args.args, dt, args.number_rows)?
        {
            return Ok(short);
        }
        let Some(first_arg) = args.args.first() else {
            return plan_err!("to_json requires 1 or 2 arguments");
        };

        let mut options = ToJsonOptions::from_columnar(
            args.args.get(1),
            &self.session_timezone,
            &args.config_options,
            self.ignore_null_fields,
        )?;

        let unwrapped_top_field = args.arg_fields.first().map(|f| unwrap_encoded_field(f));
        if let Some(unwrapped_field) = unwrapped_top_field.as_ref()
            && matches!(unwrapped_field.data_type(), DataType::Struct(_))
            && crate::scalar::variant::utils::helper::try_field_as_variant_array(unwrapped_field)
                .is_ok()
        {
            let result = crate::scalar::variant::variant_to_json::variant_to_json_columnar(
                first_arg,
                &options.temporal.timezone,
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

        let all_scalars = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let array = match first_arg {
            ColumnarValue::Array(arr) => Arc::clone(arr),
            ColumnarValue::Scalar(s) => {
                s.to_array_of_size(if all_scalars { 1 } else { args.number_rows })?
            }
        };
        let result = array_to_json_strings(&array, unwrapped_top_field.as_ref(), &mut options)?;
        if all_scalars {
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &result, 0,
            )?))
        } else {
            Ok(ColumnarValue::Array(result))
        }
    }
}

fn array_to_json_strings(
    array: &ArrayRef,
    field: Option<&Field>,
    options: &mut ToJsonOptions,
) -> Result<ArrayRef> {
    let top_qualifier = interval_metadata_for_field(field)?;
    let mut builder = StringBuilder::with_capacity(array.len(), array.get_buffer_memory_size());
    let mut cell_buf = String::with_capacity(64);

    for i in 0..array.len() {
        match resolve_encoded_cell(array.as_ref(), i)? {
            None => builder.append_null(),
            Some((leaf_arr, leaf_idx)) => {
                let json_value =
                    leaf_value_to_json(leaf_arr, leaf_idx, top_qualifier, options, &mut cell_buf)?;
                let json_string = serde_json::to_string(&json_value)
                    .map_err(|e| datafusion_common::DataFusionError::External(Box::new(e)))?;
                builder.append_value(&json_string);
            }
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
    array: &dyn Array,
    index: usize,
    qualifier: Option<SparkIntervalMetadata>,
    options: &mut ToJsonOptions,
    cell_buf: &mut String,
) -> Result<JsonValue> {
    match resolve_encoded_cell(array, index)? {
        None => Ok(JsonValue::Null),
        Some((leaf_arr, leaf_idx)) => {
            leaf_value_to_json(leaf_arr, leaf_idx, qualifier, options, cell_buf)
        }
    }
}

fn leaf_value_to_json(
    array: &dyn Array,
    index: usize,
    qualifier: Option<SparkIntervalMetadata>,
    options: &mut ToJsonOptions,
    cell_buf: &mut String,
) -> Result<JsonValue> {
    cell_buf.clear();
    if write_temporal_value(array, index, &mut options.temporal, cell_buf)? {
        return Ok(JsonValue::String(cell_buf.clone()));
    }
    if write_interval_cell(array, index, qualifier, cell_buf)? {
        return Ok(JsonValue::String(cell_buf.clone()));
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
        DataType::Float16 => {
            let arr = array
                .as_primitive_opt::<Float16Type>()
                .ok_or_else(|| exec_datafusion_err!("Failed to downcast to Float16Array"))?;
            Ok(number_from_f64(f64::from(arr.value(index))))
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
        DataType::Struct(_) => {
            let struct_array = array.as_struct_opt().ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(
                    "Failed to downcast to StructArray".to_string(),
                )
            })?;
            struct_to_json(struct_array, index, options, cell_buf)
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
            let list_array = array.as_list_opt::<i32>().ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(
                    "Failed to downcast to ListArray".to_string(),
                )
            })?;
            array_elements_to_json(
                &list_array.value(index),
                Some(elem_field.as_ref()),
                options,
                cell_buf,
            )
        }
        DataType::FixedSizeList(elem_field, _) => {
            let list_array = array.as_fixed_size_list_opt().ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(
                    "Failed to downcast to FixedSizeListArray".to_string(),
                )
            })?;
            array_elements_to_json(
                &list_array.value(index),
                Some(elem_field.as_ref()),
                options,
                cell_buf,
            )
        }
        DataType::LargeList(elem_field) => {
            let list_array = array.as_list_opt::<i64>().ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(
                    "Failed to downcast to LargeListArray".to_string(),
                )
            })?;
            array_elements_to_json(
                &list_array.value(index),
                Some(elem_field.as_ref()),
                options,
                cell_buf,
            )
        }
        DataType::ListView(elem_field) => {
            let list_array = array.as_list_view_opt::<i32>().ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(
                    "Failed to downcast to ListViewArray".to_string(),
                )
            })?;
            array_elements_to_json(
                &list_array.value(index),
                Some(elem_field.as_ref()),
                options,
                cell_buf,
            )
        }
        DataType::LargeListView(elem_field) => {
            let list_array = array.as_list_view_opt::<i64>().ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(
                    "Failed to downcast to LargeListViewArray".to_string(),
                )
            })?;
            array_elements_to_json(
                &list_array.value(index),
                Some(elem_field.as_ref()),
                options,
                cell_buf,
            )
        }
        DataType::Map(_, _) => {
            let map_array = array.as_map_opt().ok_or_else(|| {
                datafusion_common::DataFusionError::Internal(
                    "Failed to downcast to MapArray".to_string(),
                )
            })?;
            map_to_json(map_array, index, options, cell_buf)
        }
        dt => Err(datafusion_common::DataFusionError::NotImplemented(format!(
            "to_json does not support data type: {dt:?}"
        ))),
    }
}

fn struct_to_json(
    struct_array: &StructArray,
    row_index: usize,
    options: &mut ToJsonOptions,
    cell_buf: &mut String,
) -> Result<JsonValue> {
    let fields = struct_array.fields();
    let columns = struct_array.columns();
    let sorted_indices = options.sort_keys.then(|| {
        let mut indices = (0..fields.len()).collect::<Vec<_>>();
        indices.sort_by(|left, right| {
            let left_name = fields.get(*left).map_or("", |f| f.name().as_str());
            let right_name = fields.get(*right).map_or("", |f| f.name().as_str());
            compare_spark_json_keys(left_name, right_name)
        });
        indices
    });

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
        match resolve_encoded_cell(column.as_ref(), row_index)? {
            Some((leaf_arr, leaf_idx)) => {
                let qualifier = interval_metadata_for_field(Some(field.as_ref()))?;
                let value = leaf_value_to_json(leaf_arr, leaf_idx, qualifier, options, cell_buf)?;
                map.insert(field.name().clone(), value);
            }
            None if !options.ignore_null_fields => {
                map.insert(field.name().clone(), JsonValue::Null);
            }
            None => {}
        }
    }
    Ok(JsonValue::Object(map))
}

fn array_elements_to_json(
    values: &ArrayRef,
    element_field: Option<&Field>,
    options: &mut ToJsonOptions,
    cell_buf: &mut String,
) -> Result<JsonValue> {
    let elem_qualifier = interval_metadata_for_field(element_field)?;
    let mut json_values = Vec::with_capacity(values.len());
    for i in 0..values.len() {
        json_values.push(array_value_to_json(
            values.as_ref(),
            i,
            elem_qualifier,
            options,
            cell_buf,
        )?);
    }
    Ok(JsonValue::Array(json_values))
}

fn map_to_json(
    map_array: &MapArray,
    index: usize,
    options: &mut ToJsonOptions,
    cell_buf: &mut String,
) -> Result<JsonValue> {
    let struct_array = map_array.value(index);

    let fields = struct_array.fields();
    let key_qualifier = interval_metadata_for_field(fields.first().map(Arc::as_ref))?;
    let val_qualifier = interval_metadata_for_field(fields.get(1).map(Arc::as_ref))?;
    let (Some(keys), Some(values)) = (
        struct_array.columns().first(),
        struct_array.columns().get(1),
    ) else {
        return exec_err!("Map entries struct must have 2 columns");
    };

    let mut map = JsonObject::new();
    if options.sort_keys {
        let mut entries = (0..keys.len())
            .map(|i| {
                Ok((
                    map_key_to_string(keys.as_ref(), i, key_qualifier, options, cell_buf)?,
                    i,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        entries.sort_by(|(left, _), (right, _)| compare_spark_json_keys(left, right));
        for (key, i) in entries {
            let val = array_value_to_json(values.as_ref(), i, val_qualifier, options, cell_buf)?;
            map.insert(key, val);
        }
    } else {
        for i in 0..keys.len() {
            let key = map_key_to_string(keys.as_ref(), i, key_qualifier, options, cell_buf)?;
            let val = array_value_to_json(values.as_ref(), i, val_qualifier, options, cell_buf)?;
            map.insert(key, val);
        }
    }

    Ok(JsonValue::Object(map))
}

fn map_key_to_string(
    array: &dyn Array,
    index: usize,
    qualifier: Option<SparkIntervalMetadata>,
    options: &mut ToJsonOptions,
    cell_buf: &mut String,
) -> Result<String> {
    match map_key_to_json(array, index, qualifier, options, cell_buf)? {
        JsonValue::String(value) => Ok(value),
        value => serde_json::to_string(&value)
            .map_err(|error| datafusion_common::DataFusionError::External(Box::new(error))),
    }
}

fn compare_spark_json_keys(left: &str, right: &str) -> Ordering {
    left.encode_utf16().cmp(right.encode_utf16())
}

fn map_key_to_json(
    array: &dyn Array,
    index: usize,
    qualifier: Option<SparkIntervalMetadata>,
    options: &mut ToJsonOptions,
    cell_buf: &mut String,
) -> Result<JsonValue> {
    let Some((leaf_arr, leaf_idx)) = resolve_encoded_cell(array, index)? else {
        return Ok(JsonValue::Null);
    };
    if let DataType::Struct(_) = leaf_arr.data_type() {
        let struct_array = leaf_arr.as_struct_opt().ok_or_else(|| {
            datafusion_common::DataFusionError::Internal(
                "Failed to downcast to StructArray".to_string(),
            )
        })?;
        return struct_to_values_array(struct_array, leaf_idx, options, cell_buf);
    }
    leaf_value_to_json(leaf_arr, leaf_idx, qualifier, options, cell_buf)
}

fn struct_to_values_array(
    struct_array: &StructArray,
    index: usize,
    options: &mut ToJsonOptions,
    cell_buf: &mut String,
) -> Result<JsonValue> {
    let fields = struct_array.fields();
    let columns = struct_array.columns();
    let mut json_values = Vec::with_capacity(columns.len());
    for (field, column) in fields.iter().zip(columns.iter()) {
        let qualifier = interval_metadata_for_field(Some(field.as_ref()))?;
        json_values.push(array_value_to_json(
            column.as_ref(),
            index,
            qualifier,
            options,
            cell_buf,
        )?);
    }
    Ok(JsonValue::Array(json_values))
}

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

fn format_decimal256(value: i256, scale: i8) -> String {
    let raw = value.to_string();
    let (sign, digits) = match raw.strip_prefix('-') {
        Some(digits) => ("-", digits),
        None => ("", raw.as_str()),
    };
    format_decimal_digits(sign, digits, scale)
}

fn decimal256_to_json_number(value: i256, scale: i8) -> Result<JsonValue> {
    let decimal_str = format_decimal256(value, scale);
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

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::ListArray;
    use datafusion::arrow::buffer::{OffsetBuffer, ScalarBuffer};
    use datafusion::arrow::datatypes::Fields;
    use sail_common::spec::{
        SAIL_MAP_FIELD_NAME, SAIL_MAP_KEY_FIELD_NAME, SAIL_MAP_VALUE_FIELD_NAME,
    };

    use super::*;

    fn default_test_options() -> Result<ToJsonOptions> {
        ToJsonOptions::from_columnar(
            None,
            &PinnedTimeZone::new("UTC"),
            &ConfigOptions::default(),
            true,
        )
    }

    fn run_to_json(args: &[ArrayRef], tz: &Arc<str>, ignore_null_fields: bool) -> Result<ArrayRef> {
        let num_rows = args.first().map_or(0, |a| a.len());
        let arg_fields = args
            .iter()
            .enumerate()
            .map(|(i, a)| Arc::new(Field::new(format!("arg{i}"), a.data_type().clone(), true)))
            .collect::<Vec<_>>();
        let col_args = args
            .iter()
            .cloned()
            .map(ColumnarValue::Array)
            .collect::<Vec<_>>();
        let udf = ToJson::new(Arc::clone(tz)).with_ignore_null_fields(ignore_null_fields);
        let return_field = Arc::new(Field::new("to_json", DataType::Utf8, true));
        let out = udf.invoke_with_args(ScalarFunctionArgs {
            args: col_args,
            arg_fields,
            number_rows: num_rows,
            return_field,
            config_options: Arc::new(ConfigOptions::default()),
        })?;
        out.to_array(num_rows)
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

        let mut opts = default_test_options()?;
        let mut cell_buf = String::new();
        let default_json = struct_to_json(&outer, 0, &mut opts, &mut cell_buf)?;
        assert_eq!(
            json_string(&default_json)?,
            r#"{"zeta":[{"zeta_inner":"z","alpha_inner":"a"}],"alpha":"a","mid":"m"}"#
        );

        let mut sorted_opts = ToJsonOptions {
            sort_keys: true,
            ..default_test_options()?
        };
        let sorted_json = struct_to_json(&outer, 0, &mut sorted_opts, &mut cell_buf)?;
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

        let mut opts = default_test_options()?;
        let mut cell_buf = String::new();
        let default_json = map_to_json(&outer, 0, &mut opts, &mut cell_buf)?;
        assert_eq!(
            json_string(&default_json)?,
            r#"{"zeta":{"zeta_inner":"z","alpha_inner":"a"},"alpha":{"zeta_inner":"Z","alpha_inner":"A"}}"#
        );

        let option_map = ColumnarValue::Array(Arc::new(make_map_array(
            Arc::new(StringArray::from(vec![ToJsonOptions::SORT_KEYS_OPTION])),
            Arc::new(StringArray::from(vec!["TRUE"])),
            vec![0, 1],
        )?));
        let mut sorted_opts = ToJsonOptions::from_columnar(
            Some(&option_map),
            &PinnedTimeZone::new("UTC"),
            &ConfigOptions::default(),
            true,
        )?;
        let sorted_json = map_to_json(&outer, 0, &mut sorted_opts, &mut cell_buf)?;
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

        let mut opts = default_test_options()?;
        let mut cell_buf = String::new();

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
            let val = struct_to_json(&struct_arr, i, &mut opts, &mut cell_buf)?;
            assert_eq!(json_string(&val)?, *exp);
        }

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
            json_string(&struct_to_json(&wide_struct, 0, &mut opts, &mut cell_buf)?)?,
            r#"{"d":12.500000000,"e":1.00}"#
        );
        assert_eq!(
            json_string(&struct_to_json(&wide_struct, 1, &mut opts, &mut cell_buf)?)?,
            r#"{"d":12345678901234567890.123456789,"e":-0.50}"#
        );

        let map_arr = make_map_array(
            Arc::new(Decimal128Array::from(vec![Some(-50_i128)]).with_precision_and_scale(10, 2)?),
            Arc::new(
                Decimal128Array::from(vec![Some(12_500_000_000_i128)])
                    .with_precision_and_scale(38, 9)?,
            ),
            vec![0, 1],
        )?;
        assert_eq!(
            json_string(&map_to_json(&map_arr, 0, &mut opts, &mut cell_buf)?)?,
            r#"{"-0.50":12.500000000}"#
        );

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
            let val = struct_to_json(&sci_struct, i, &mut opts, &mut cell_buf)?;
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

        let res = run_to_json(std::slice::from_ref(&outer), &tz, true)?;
        assert_eq!(
            res.as_string::<i32>().value(0),
            r#"{"a":1,"nested":{"x":10}}"#
        );

        let res = run_to_json(std::slice::from_ref(&outer), &tz, false)?;
        assert_eq!(
            res.as_string::<i32>().value(0),
            r#"{"a":1,"b":null,"c":null,"nested":{"x":10,"y":null},"null_nested":null}"#
        );

        let opts_false = Arc::new(make_map_array(
            Arc::new(StringArray::from(vec!["ignoreNullFields"])),
            Arc::new(StringArray::from(vec!["false"])),
            vec![0, 1],
        )?) as ArrayRef;
        let res = run_to_json(&[Arc::clone(&outer), opts_false], &tz, true)?;
        assert_eq!(
            res.as_string::<i32>().value(0),
            r#"{"a":1,"b":null,"c":null,"nested":{"x":10,"y":null},"null_nested":null}"#
        );

        let opts_true = Arc::new(make_map_array(
            Arc::new(StringArray::from(vec!["IGNORENULLFIELDS"])),
            Arc::new(StringArray::from(vec!["TRUE"])),
            vec![0, 1],
        )?) as ArrayRef;
        let res = run_to_json(&[Arc::clone(&outer), opts_true], &tz, false)?;
        assert_eq!(
            res.as_string::<i32>().value(0),
            r#"{"a":1,"nested":{"x":10}}"#
        );

        let opts_bad = Arc::new(make_map_array(
            Arc::new(StringArray::from(vec!["ignoreNullFields"])),
            Arc::new(StringArray::from(vec!["invalid"])),
            vec![0, 1],
        )?) as ArrayRef;
        assert!(run_to_json(&[outer, opts_bad], &tz, true).is_err());

        Ok(())
    }
}
