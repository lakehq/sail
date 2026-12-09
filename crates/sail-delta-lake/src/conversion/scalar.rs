// SPDX-License-Identifier: Apache-2.0
// SPDX-FileComment: Credit: https://github.com/delta-io/delta-rs/blob/3607c314cbdd2ad06c6ee0677b92a29f695c71f3/crates/core/src/kernel/scalars.rs
// SPDX-FileAttributionText: License: https://github.com/delta-io/delta-rs/blob/5575ad16bf641420404611d65f4ad7626e9acb16/LICENSE.txt
// SPDX-FileCopyrightText: Copyright (2020) QP Hou and a number of other contributors.
// SPDX-FileCopyrightText: Portions Copyright (2025) LakeSail, Inc.
// SPDX-FileContributor: Modified by LakeSail, Inc. in 2025

use std::borrow::Cow;
use std::fmt::Write;
use std::sync::Arc;

use chrono::{DateTime, TimeZone, Utc};
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, Float16Array, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, LargeStringArray, RecordBatch, StringArray, StructArray, UInt8Array,
    UInt16Array, UInt32Array, UInt64Array,
};
use datafusion::arrow::compute::{CastOptions, cast, cast_with_options};
use datafusion::arrow::datatypes::{
    ArrowPrimitiveType, DataType as ArrowDataType, Float16Type, i256,
};
use datafusion::common::scalar::ScalarValue;
use datafusion::common::{DataFusionError, Result as DataFusionResult};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde_json::Value;

use crate::spec::statistics::is_binary_like_arrow_type;
use crate::spec::{
    ColumnValueStat, DeltaError as DeltaTableError, DeltaResult as DeltaResultLocal, StatValue,
};

pub(crate) type F16 = <Float16Type as ArrowPrimitiveType>::Native;

pub(crate) const CANONICAL_F16_NAN_BITS: u16 = 0x7e00;
pub(crate) const CANONICAL_F32_NAN_BITS: u32 = 0x7fc0_0000;
pub(crate) const CANONICAL_F64_NAN_BITS: u64 = 0x7ff8_0000_0000_0000;

#[inline]
pub(crate) fn canonicalize_f16(v: F16) -> F16 {
    if v.is_nan() {
        F16::from_bits(CANONICAL_F16_NAN_BITS)
    } else if v == F16::ZERO {
        F16::ZERO
    } else {
        v
    }
}

#[inline]
pub(crate) fn canonicalize_f32(v: f32) -> f32 {
    if v.is_nan() {
        f32::from_bits(CANONICAL_F32_NAN_BITS)
    } else if v == 0.0 {
        0.0
    } else {
        v
    }
}

#[inline]
pub(crate) fn canonicalize_f64(v: f64) -> f64 {
    if v.is_nan() {
        f64::from_bits(CANONICAL_F64_NAN_BITS)
    } else if v == 0.0 {
        0.0
    } else {
        v
    }
}

#[inline]
pub(crate) fn format_delta_non_finite_float(v: f64) -> &'static str {
    if v.is_nan() {
        "NaN"
    } else if v.is_sign_positive() {
        "Infinity"
    } else {
        "-Infinity"
    }
}

fn parse_delta_float_str_f64(raw: &str) -> Option<f64> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("nan")
        || trimmed.eq_ignore_ascii_case("+nan")
        || trimmed.eq_ignore_ascii_case("-nan")
    {
        return Some(f64::from_bits(CANONICAL_F64_NAN_BITS));
    }
    if trimmed.eq_ignore_ascii_case("infinity")
        || trimmed.eq_ignore_ascii_case("+infinity")
        || trimmed.eq_ignore_ascii_case("inf")
        || trimmed.eq_ignore_ascii_case("+inf")
    {
        return Some(f64::INFINITY);
    }
    if trimmed.eq_ignore_ascii_case("-infinity") || trimmed.eq_ignore_ascii_case("-inf") {
        return Some(f64::NEG_INFINITY);
    }
    trimmed.parse::<f64>().ok().map(canonicalize_f64)
}

fn parse_delta_float_str_f32(raw: &str) -> Option<f32> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("nan")
        || trimmed.eq_ignore_ascii_case("+nan")
        || trimmed.eq_ignore_ascii_case("-nan")
    {
        return Some(f32::from_bits(CANONICAL_F32_NAN_BITS));
    }
    if trimmed.eq_ignore_ascii_case("infinity")
        || trimmed.eq_ignore_ascii_case("+infinity")
        || trimmed.eq_ignore_ascii_case("inf")
        || trimmed.eq_ignore_ascii_case("+inf")
    {
        return Some(f32::INFINITY);
    }
    if trimmed.eq_ignore_ascii_case("-infinity") || trimmed.eq_ignore_ascii_case("-inf") {
        return Some(f32::NEG_INFINITY);
    }
    trimmed.parse::<f32>().ok().map(canonicalize_f32)
}

fn parse_delta_float_str_f16(raw: &str) -> Option<F16> {
    parse_delta_float_str_f32(raw).map(|v| canonicalize_f16(F16::from_f32(v)))
}

fn is_arrow_struct_bound_eligible(dt: &ArrowDataType) -> bool {
    if is_binary_like_arrow_type(dt) {
        return false;
    }
    match dt {
        ArrowDataType::Int8
        | ArrowDataType::Int16
        | ArrowDataType::Int32
        | ArrowDataType::Int64
        | ArrowDataType::UInt8
        | ArrowDataType::UInt16
        | ArrowDataType::UInt32
        | ArrowDataType::UInt64
        | ArrowDataType::Float16
        | ArrowDataType::Float32
        | ArrowDataType::Float64
        | ArrowDataType::Decimal32(_, _)
        | ArrowDataType::Decimal64(_, _)
        | ArrowDataType::Decimal128(_, _)
        | ArrowDataType::Decimal256(_, _)
        | ArrowDataType::Date32
        | ArrowDataType::Date64
        | ArrowDataType::Timestamp(_, _)
        | ArrowDataType::Utf8
        | ArrowDataType::LargeUtf8
        | ArrowDataType::Utf8View => true,
        ArrowDataType::Dictionary(_, value_type) => is_arrow_struct_bound_eligible(value_type),
        ArrowDataType::RunEndEncoded(_, values_field) => {
            is_arrow_struct_bound_eligible(values_field.data_type())
        }
        ArrowDataType::Struct(fields) => {
            !fields.is_empty()
                && fields
                    .iter()
                    .all(|field| is_arrow_struct_bound_eligible(field.data_type()))
        }
        _ => false,
    }
}

pub const NULL_PARTITION_VALUE_DATA_PATH: &str = "__HIVE_DEFAULT_PARTITION__";

const RFC3986_PART: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

#[derive(Debug)]
pub struct ScalarConverter;

impl ScalarConverter {
    pub fn stat_values_to_array(
        values: &[Option<&StatValue>],
        field_dt: &ArrowDataType,
    ) -> DataFusionResult<Option<ArrayRef>> {
        if is_binary_like_arrow_type(field_dt) {
            return Ok(None);
        }

        macro_rules! typed_array {
            ($array_ty:ty, $extract:expr_2021) => {{
                let mut out = Vec::with_capacity(values.len());
                for value in values {
                    match value {
                        None => out.push(None),
                        Some(StatValue::Null) => out.push(None),
                        Some(value) => {
                            let Some(converted) = $extract(value) else {
                                return Ok(None);
                            };
                            out.push(Some(converted));
                        }
                    }
                }
                Ok(Some(Arc::new(<$array_ty>::from(out)) as ArrayRef))
            }};
        }

        match field_dt {
            ArrowDataType::Boolean => typed_array!(BooleanArray, |value: &StatValue| match value {
                StatValue::Boolean(value) => Some(*value),
                _ => None,
            }),
            ArrowDataType::Int8 => {
                typed_array!(Int8Array, |value: &StatValue| match value {
                    StatValue::Number(value) => value.as_i64().and_then(|v| i8::try_from(v).ok()),
                    _ => None,
                })
            }
            ArrowDataType::Int16 => {
                typed_array!(Int16Array, |value: &StatValue| match value {
                    StatValue::Number(value) => value.as_i64().and_then(|v| i16::try_from(v).ok()),
                    _ => None,
                })
            }
            ArrowDataType::Int32 => {
                typed_array!(Int32Array, |value: &StatValue| match value {
                    StatValue::Number(value) => value.as_i64().and_then(|v| i32::try_from(v).ok()),
                    _ => None,
                })
            }
            ArrowDataType::Int64 => typed_array!(Int64Array, |value: &StatValue| match value {
                StatValue::Number(value) => value.as_i64(),
                _ => None,
            }),
            ArrowDataType::UInt8 => {
                typed_array!(UInt8Array, |value: &StatValue| match value {
                    StatValue::Number(value) => value.as_u64().and_then(|v| u8::try_from(v).ok()),
                    _ => None,
                })
            }
            ArrowDataType::UInt16 => {
                typed_array!(UInt16Array, |value: &StatValue| match value {
                    StatValue::Number(value) => value.as_u64().and_then(|v| u16::try_from(v).ok()),
                    _ => None,
                })
            }
            ArrowDataType::UInt32 => {
                typed_array!(UInt32Array, |value: &StatValue| match value {
                    StatValue::Number(value) => value.as_u64().and_then(|v| u32::try_from(v).ok()),
                    _ => None,
                })
            }
            ArrowDataType::UInt64 => typed_array!(UInt64Array, |value: &StatValue| match value {
                StatValue::Number(value) => value.as_u64(),
                _ => None,
            }),
            ArrowDataType::Float16 => {
                typed_array!(Float16Array, |value: &StatValue| match value {
                    StatValue::Number(value) => value
                        .as_f64()
                        .map(|v| canonicalize_f16(F16::from_f32(v as f32))),
                    StatValue::ExactNumber(value) => parse_delta_float_str_f16(value.get()),
                    StatValue::String(value) => parse_delta_float_str_f16(value),
                    _ => None,
                })
            }
            ArrowDataType::Float32 => {
                typed_array!(Float32Array, |value: &StatValue| match value {
                    StatValue::Number(value) => value.as_f64().map(|v| canonicalize_f32(v as f32)),
                    StatValue::ExactNumber(value) => parse_delta_float_str_f32(value.get()),
                    StatValue::String(value) => parse_delta_float_str_f32(value),
                    _ => None,
                })
            }
            ArrowDataType::Float64 => typed_array!(Float64Array, |value: &StatValue| match value {
                StatValue::Number(value) => value.as_f64().map(canonicalize_f64),
                StatValue::ExactNumber(value) => parse_delta_float_str_f64(value.get()),
                StatValue::String(value) => parse_delta_float_str_f64(value),
                _ => None,
            }),
            ArrowDataType::Utf8 => typed_array!(StringArray, |value: &StatValue| match value {
                StatValue::String(value) => Some(value.clone()),
                _ => None,
            }),
            ArrowDataType::LargeUtf8 => {
                typed_array!(LargeStringArray, |value: &StatValue| match value {
                    StatValue::String(value) => Some(value.clone()),
                    _ => None,
                })
            }
            _ => Ok(None),
        }
    }

    pub fn stat_value_to_arrow_scalar_value(
        stat_val: &StatValue,
        field_dt: &ArrowDataType,
    ) -> DataFusionResult<Option<ScalarValue>> {
        if is_binary_like_arrow_type(field_dt) {
            return Ok(None);
        }
        match stat_val {
            StatValue::Null => Ok(Some(ScalarValue::try_new_null(field_dt)?)),
            StatValue::Boolean(value) => Self::bool_to_arrow_scalar_value(*value, field_dt),
            StatValue::Number(value) => Self::number_to_arrow_scalar_value(value, field_dt),
            StatValue::ExactNumber(value) => {
                Self::string_json_to_arrow_scalar_value(value.get(), field_dt)
            }
            StatValue::String(value) => Self::string_json_to_arrow_scalar_value(value, field_dt),
        }
    }

    pub(crate) fn column_value_stat_to_arrow_scalar_value(
        column_stat: &ColumnValueStat,
        field_dt: &ArrowDataType,
    ) -> DataFusionResult<Option<ScalarValue>> {
        if is_binary_like_arrow_type(field_dt) {
            return Ok(None);
        }
        match (column_stat, field_dt) {
            (ColumnValueStat::Value(value), _) => {
                Self::stat_value_to_arrow_scalar_value(value, field_dt)
            }
            (ColumnValueStat::Column(values), ArrowDataType::Struct(fields)) => {
                if !is_arrow_struct_bound_eligible(field_dt) {
                    return Ok(None);
                }
                let mut arrays = Vec::with_capacity(fields.len());
                for field in fields {
                    let scalar = match values.get(field.name()) {
                        Some(value) => match Self::column_value_stat_to_arrow_scalar_value(
                            value,
                            field.data_type(),
                        )? {
                            Some(scalar) if !scalar.is_null() => scalar,
                            _ if field.is_nullable() => return Ok(None),
                            _ => ScalarValue::try_new_null(field.data_type())?,
                        },
                        None if field.is_nullable() => return Ok(None),
                        None => ScalarValue::try_new_null(field.data_type())?,
                    };
                    arrays.push(scalar.to_array_of_size(1)?);
                }
                // Missing statistics on a required child violate its non-null constraint.
                // Return an error so scan planning can discard this unusable bound.
                Ok(Some(ScalarValue::Struct(Arc::new(
                    StructArray::try_new_with_length(fields.clone(), arrays, None, 1)?,
                ))))
            }
            _ => Ok(None),
        }
    }

    pub fn string_values_to_array(
        values: &[Option<&str>],
        field_dt: &ArrowDataType,
    ) -> DataFusionResult<ArrayRef> {
        let utf8_array: ArrayRef = Arc::new(StringArray::from(
            values
                .iter()
                .map(|value| value.map(ToOwned::to_owned))
                .collect::<Vec<_>>(),
        ));

        match field_dt {
            ArrowDataType::Utf8 => Ok(utf8_array),
            ArrowDataType::LargeUtf8 => Ok(Arc::new(LargeStringArray::from(
                values
                    .iter()
                    .map(|value| value.map(ToOwned::to_owned))
                    .collect::<Vec<_>>(),
            ))),
            _ => Ok(cast(&utf8_array, field_dt)?),
        }
    }

    pub fn json_to_arrow_scalar_value(
        stat_val: &serde_json::Value,
        field_dt: &ArrowDataType,
    ) -> DataFusionResult<Option<ScalarValue>> {
        let Some(stat_val) = (match stat_val {
            serde_json::Value::Array(_) | serde_json::Value::Object(_) => None,
            serde_json::Value::Null => Some(StatValue::Null),
            serde_json::Value::Bool(value) => Some(StatValue::Boolean(*value)),
            serde_json::Value::Number(value) => Some(StatValue::Number(value.clone())),
            serde_json::Value::String(value) => Some(StatValue::String(value.clone())),
        }) else {
            return Ok(None);
        };
        Self::stat_value_to_arrow_scalar_value(&stat_val, field_dt)
    }

    fn string_json_to_arrow_scalar_value(
        value: &str,
        field_dt: &ArrowDataType,
    ) -> DataFusionResult<Option<ScalarValue>> {
        match field_dt {
            ArrowDataType::Utf8 => Ok(Some(ScalarValue::Utf8(Some(value.to_string())))),
            ArrowDataType::LargeUtf8 => Ok(Some(ScalarValue::LargeUtf8(Some(value.to_string())))),
            ArrowDataType::Utf8View => Ok(Some(ScalarValue::Utf8View(Some(value.to_string())))),
            _ => Ok(Some(Self::string_to_arrow_scalar_value(value, field_dt)?)),
        }
    }

    fn bool_to_arrow_scalar_value(
        value: bool,
        field_dt: &ArrowDataType,
    ) -> DataFusionResult<Option<ScalarValue>> {
        match field_dt {
            ArrowDataType::Boolean => Ok(Some(ScalarValue::Boolean(Some(value)))),
            _ => Ok(Some(Self::string_to_arrow_scalar_value(
                if value { "true" } else { "false" },
                field_dt,
            )?)),
        }
    }

    fn number_to_arrow_scalar_value(
        value: &serde_json::Number,
        field_dt: &ArrowDataType,
    ) -> DataFusionResult<Option<ScalarValue>> {
        let scalar = match field_dt {
            ArrowDataType::Int8 => value
                .as_i64()
                .and_then(|v| i8::try_from(v).ok())
                .map(|v| ScalarValue::Int8(Some(v))),
            ArrowDataType::Int16 => value
                .as_i64()
                .and_then(|v| i16::try_from(v).ok())
                .map(|v| ScalarValue::Int16(Some(v))),
            ArrowDataType::Int32 => value
                .as_i64()
                .and_then(|v| i32::try_from(v).ok())
                .map(|v| ScalarValue::Int32(Some(v))),
            ArrowDataType::Int64 => value.as_i64().map(|v| ScalarValue::Int64(Some(v))),
            ArrowDataType::UInt8 => value
                .as_u64()
                .and_then(|v| u8::try_from(v).ok())
                .map(|v| ScalarValue::UInt8(Some(v))),
            ArrowDataType::UInt16 => value
                .as_u64()
                .and_then(|v| u16::try_from(v).ok())
                .map(|v| ScalarValue::UInt16(Some(v))),
            ArrowDataType::UInt32 => value
                .as_u64()
                .and_then(|v| u32::try_from(v).ok())
                .map(|v| ScalarValue::UInt32(Some(v))),
            ArrowDataType::UInt64 => value.as_u64().map(|v| ScalarValue::UInt64(Some(v))),
            ArrowDataType::Float16 => value
                .as_f64()
                .map(|v| ScalarValue::Float16(Some(canonicalize_f16(F16::from_f32(v as f32))))),
            ArrowDataType::Float32 => value
                .as_f64()
                .map(|v| ScalarValue::Float32(Some(canonicalize_f32(v as f32)))),
            ArrowDataType::Float64 => value
                .as_f64()
                .map(|v| ScalarValue::Float64(Some(canonicalize_f64(v)))),
            _ => None,
        };

        match scalar {
            Some(scalar) => Ok(Some(scalar)),
            None => Ok(Some(Self::string_to_arrow_scalar_value(
                &value.to_string(),
                field_dt,
            )?)),
        }
    }

    pub fn string_to_arrow_scalar_value(
        value: &str,
        field_dt: &ArrowDataType,
    ) -> DataFusionResult<ScalarValue> {
        match field_dt {
            ArrowDataType::Float16 => parse_delta_float_str_f16(value)
                .map(|v| ScalarValue::Float16(Some(v)))
                .ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "Cannot cast string '{value}' to value of Float16 type"
                    ))
                }),
            ArrowDataType::Float32 => parse_delta_float_str_f32(value)
                .map(|v| ScalarValue::Float32(Some(v)))
                .ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "Cannot cast string '{value}' to value of Float32 type"
                    ))
                }),
            ArrowDataType::Float64 => parse_delta_float_str_f64(value)
                .map(|v| ScalarValue::Float64(Some(v)))
                .ok_or_else(|| {
                    DataFusionError::Execution(format!(
                        "Cannot cast string '{value}' to value of Float64 type"
                    ))
                }),
            ArrowDataType::Timestamp(_, _) => Self::parse_timestamp_str(value, field_dt),
            ArrowDataType::Date32 => Self::parse_date_str(value, field_dt),
            _ => ScalarValue::try_from_string(value.to_string(), field_dt),
        }
    }

    /// Convert a column from a `RecordBatch` into a `Vec<ScalarValue>` for partition value use.
    pub fn column_to_scalar_values(
        batch: &RecordBatch,
        col_idx: usize,
    ) -> DeltaResultLocal<Vec<ScalarValue>> {
        let col = batch.column(col_idx);
        (0..col.len())
            .map(|i| {
                ScalarValue::try_from_array(col.as_ref(), i)
                    .map_err(|e| DeltaTableError::generic(format!("Failed to read scalar: {e}")))
            })
            .collect()
    }

    fn parse_date_str(date_str: &str, field_dt: &ArrowDataType) -> DataFusionResult<ScalarValue> {
        let time_micro =
            ScalarValue::try_from_string(date_str.to_string(), &ArrowDataType::Date32)?;
        let cast_arr = cast_with_options(
            &time_micro.to_array()?,
            field_dt,
            &CastOptions {
                safe: false,
                ..Default::default()
            },
        )?;
        ScalarValue::try_from_array(&cast_arr, 0)
    }

    fn parse_timestamp_str(
        timestamp_str: &str,
        field_dt: &ArrowDataType,
    ) -> DataFusionResult<ScalarValue> {
        ScalarValue::try_from_string(timestamp_str.to_string(), field_dt)
    }
}

fn encode_partition_value(value: &str) -> String {
    utf8_percent_encode(value, RFC3986_PART).to_string()
}

/// Extension trait providing Delta-specific serialization and extraction for `ScalarValue`.
pub trait ScalarExt: Sized {
    /// Serialize to a partition value string (Delta log format).
    fn serialize(&self) -> Cow<'_, str>;
    /// Serialize with percent-encoding for use in Hive partition paths.
    fn serialize_encoded(&self) -> String;
    /// Extract a scalar from an Arrow array at the given index.
    fn from_array(arr: &dyn Array, index: usize) -> Option<Self>;
    /// Convert to a `serde_json::Value`.
    fn to_json(&self) -> Value;
}

impl ScalarExt for ScalarValue {
    fn serialize(&self) -> Cow<'_, str> {
        match self {
            ScalarValue::Utf8(Some(v))
            | ScalarValue::LargeUtf8(Some(v))
            | ScalarValue::Utf8View(Some(v)) => Cow::Borrowed(v.as_str()),
            ScalarValue::Int8(Some(v)) => Cow::Owned(v.to_string()),
            ScalarValue::Int16(Some(v)) => Cow::Owned(v.to_string()),
            ScalarValue::Int32(Some(v)) => Cow::Owned(v.to_string()),
            ScalarValue::Int64(Some(v)) => Cow::Owned(v.to_string()),
            ScalarValue::UInt8(Some(v)) => Cow::Owned(v.to_string()),
            ScalarValue::UInt16(Some(v)) => Cow::Owned(v.to_string()),
            ScalarValue::UInt32(Some(v)) => Cow::Owned(v.to_string()),
            ScalarValue::UInt64(Some(v)) => Cow::Owned(v.to_string()),
            ScalarValue::Float16(Some(v)) => {
                if !v.is_finite() {
                    Cow::Borrowed(format_delta_non_finite_float(f64::from(v.to_f32())))
                } else {
                    Cow::Owned(canonicalize_f16(*v).to_string())
                }
            }
            ScalarValue::Float32(Some(v)) => {
                if !v.is_finite() {
                    Cow::Borrowed(format_delta_non_finite_float(f64::from(*v)))
                } else {
                    Cow::Owned(canonicalize_f32(*v).to_string())
                }
            }
            ScalarValue::Float64(Some(v)) => {
                if !v.is_finite() {
                    Cow::Borrowed(format_delta_non_finite_float(*v))
                } else {
                    Cow::Owned(canonicalize_f64(*v).to_string())
                }
            }
            ScalarValue::Boolean(Some(v)) => Cow::Owned(v.to_string()),
            ScalarValue::TimestampMicrosecond(Some(ts), _) => Cow::Owned(format_timestamp(*ts)),
            ScalarValue::Date32(Some(days)) => Cow::Owned(format_date(*days)),
            ScalarValue::Decimal32(Some(bits), _, scale) => {
                Cow::Owned(serialize_decimal_i32(*bits, *scale))
            }
            ScalarValue::Decimal64(Some(bits), _, scale) => {
                Cow::Owned(serialize_decimal_i64(*bits, *scale))
            }
            ScalarValue::Decimal128(Some(bits), _, scale) => {
                Cow::Owned(serialize_decimal(*bits, *scale))
            }
            ScalarValue::Decimal256(Some(bits), _, scale) => {
                Cow::Owned(serialize_decimal_i256(*bits, *scale))
            }
            ScalarValue::Binary(Some(bytes))
            | ScalarValue::LargeBinary(Some(bytes))
            | ScalarValue::BinaryView(Some(bytes)) => {
                Cow::Owned(create_escaped_binary_string(bytes.as_slice()))
            }
            ScalarValue::FixedSizeBinary(_, Some(bytes)) => {
                Cow::Owned(create_escaped_binary_string(bytes.as_slice()))
            }
            _ if self.is_null() => Cow::Borrowed("null"),
            other => Cow::Owned(other.to_string()),
        }
    }

    fn serialize_encoded(&self) -> String {
        if self.is_null() {
            return NULL_PARTITION_VALUE_DATA_PATH.to_string();
        }
        let serialized = self.serialize();
        if serialized.is_empty() {
            return NULL_PARTITION_VALUE_DATA_PATH.to_string();
        }
        encode_partition_value(serialized.as_ref())
    }

    fn from_array(arr: &dyn Array, index: usize) -> Option<Self> {
        if arr.len() <= index {
            return None;
        }
        ScalarValue::try_from_array(arr, index).ok()
    }

    fn to_json(&self) -> Value {
        match self {
            ScalarValue::Utf8(Some(v))
            | ScalarValue::LargeUtf8(Some(v))
            | ScalarValue::Utf8View(Some(v)) => Value::String(v.clone()),
            ScalarValue::Int8(Some(v)) => Value::Number((*v).into()),
            ScalarValue::Int16(Some(v)) => Value::Number((*v).into()),
            ScalarValue::Int32(Some(v)) => Value::Number((*v).into()),
            ScalarValue::Int64(Some(v)) => Value::Number((*v).into()),
            ScalarValue::UInt8(Some(v)) => Value::Number((*v).into()),
            ScalarValue::UInt16(Some(v)) => Value::Number((*v).into()),
            ScalarValue::UInt32(Some(v)) => Value::Number((*v).into()),
            ScalarValue::UInt64(Some(v)) => Value::Number((*v).into()),
            ScalarValue::Float16(Some(v)) => number_from_f64(f64::from(v.to_f32())),
            ScalarValue::Float32(Some(v)) => number_from_f64(f64::from(*v)),
            ScalarValue::Float64(Some(v)) => number_from_f64(*v),
            ScalarValue::Boolean(Some(v)) => Value::Bool(*v),
            ScalarValue::TimestampMicrosecond(Some(ts), _) => Value::String(format_timestamp(*ts)),
            ScalarValue::Date32(Some(days)) => Value::String(format_date(*days)),
            ScalarValue::Decimal32(Some(bits), _, scale) => {
                Value::String(serialize_decimal_i32(*bits, *scale))
            }
            ScalarValue::Decimal64(Some(bits), _, scale) => {
                Value::String(serialize_decimal_i64(*bits, *scale))
            }
            ScalarValue::Decimal128(Some(bits), _, scale) => {
                Value::String(serialize_decimal(*bits, *scale))
            }
            ScalarValue::Decimal256(Some(bits), _, scale) => {
                Value::String(serialize_decimal_i256(*bits, *scale))
            }
            ScalarValue::Binary(Some(bytes))
            | ScalarValue::LargeBinary(Some(bytes))
            | ScalarValue::BinaryView(Some(bytes)) => {
                Value::String(create_escaped_binary_string(bytes.as_slice()))
            }
            ScalarValue::FixedSizeBinary(_, Some(bytes)) => {
                Value::String(create_escaped_binary_string(bytes.as_slice()))
            }
            ScalarValue::Struct(struct_array) => {
                let fields = struct_array.fields();
                let map: serde_json::Map<String, Value> = fields
                    .iter()
                    .enumerate()
                    .map(|(i, field)| {
                        let col = struct_array.column(i);
                        let sv = ScalarValue::try_from_array(col.as_ref(), 0)
                            .unwrap_or(ScalarValue::Null);
                        (field.name().clone(), sv.to_json())
                    })
                    .collect();
                Value::Object(map)
            }
            ScalarValue::List(list_array) => {
                let values: Vec<Value> = (0..list_array.len())
                    .map(|i| {
                        ScalarValue::try_from_array(list_array.as_ref(), i)
                            .map(|sv| sv.to_json())
                            .unwrap_or(Value::Null)
                    })
                    .collect();
                Value::Array(values)
            }
            _ if self.is_null() => Value::Null,
            other => Value::String(other.to_string()),
        }
    }
}

fn format_timestamp(value: i64) -> String {
    Utc.timestamp_micros(value)
        .single()
        .map(|ts| ts.format("%Y-%m-%d %H:%M:%S%.6f").to_string())
        .unwrap_or_else(|| value.to_string())
}

fn format_date(days: i32) -> String {
    DateTime::from_timestamp(days as i64 * 24 * 3600, 0)
        .map(|date| date.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| days.to_string())
}

fn format_signed_decimal_digits(is_negative: bool, abs_digits: &str, scale: i8) -> String {
    let scale_i16 = i16::from(scale);
    if scale_i16 == 0 {
        if is_negative && abs_digits != "0" {
            return format!("-{abs_digits}");
        }
        return abs_digits.to_string();
    }
    if scale_i16 < 0 {
        if abs_digits == "0" {
            return "0".to_string();
        }
        let trailing_zeros = usize::try_from(-scale_i16).unwrap_or(0);
        let mut out = String::with_capacity(
            abs_digits
                .len()
                .saturating_add(trailing_zeros)
                .saturating_add(usize::from(is_negative)),
        );
        if is_negative {
            out.push('-');
        }
        out.push_str(abs_digits);
        out.extend(std::iter::repeat_n('0', trailing_zeros));
        return out;
    }

    let scale_usize = usize::try_from(scale_i16).unwrap_or(0);
    let mut out = String::with_capacity(abs_digits.len().max(scale_usize).saturating_add(3));
    if is_negative && abs_digits != "0" {
        out.push('-');
    }
    if let Some(int_len) = abs_digits.len().checked_sub(scale_usize)
        && int_len > 0
        && let Some((whole, frac)) = abs_digits.split_at_checked(int_len)
    {
        out.push_str(whole);
        out.push('.');
        out.push_str(frac);
    } else {
        out.push_str("0.");
        out.extend(std::iter::repeat_n(
            '0',
            scale_usize.saturating_sub(abs_digits.len()),
        ));
        out.push_str(abs_digits);
    }
    out
}

fn serialize_decimal_i32(bits: i32, scale: i8) -> String {
    format_signed_decimal_digits(bits < 0, &bits.unsigned_abs().to_string(), scale)
}

fn serialize_decimal_i64(bits: i64, scale: i8) -> String {
    format_signed_decimal_digits(bits < 0, &bits.unsigned_abs().to_string(), scale)
}

fn serialize_decimal(bits: i128, scale: i8) -> String {
    format_signed_decimal_digits(bits < 0, &bits.unsigned_abs().to_string(), scale)
}

fn serialize_decimal_i256(bits: i256, scale: i8) -> String {
    let raw = bits.to_string();
    let (is_negative, abs_digits) = match raw.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, raw.as_str()),
    };
    format_signed_decimal_digits(is_negative, abs_digits, scale)
}

fn create_escaped_binary_string(bytes: &[u8]) -> String {
    let mut escaped = String::with_capacity(bytes.len() * 6);
    for byte in bytes {
        let _ = write!(escaped, "\\u{:04X}", byte);
    }
    escaped
}

fn number_from_f64(value: f64) -> Value {
    if !value.is_finite() {
        return Value::String(format_delta_non_finite_float(value).to_string());
    }
    let normalized = canonicalize_f64(value);
    serde_json::Number::from_f64(normalized)
        .map(Value::Number)
        .unwrap_or_else(|| Value::String(format_delta_non_finite_float(normalized).to_string()))
}

/// Parse a partition value string into a `ScalarValue` for the given Arrow data type.
///
/// This implements Delta-specific parsing rules for partition values stored in the log.
pub fn parse_partition_value(raw: &str, field_dt: &ArrowDataType) -> DeltaResultLocal<ScalarValue> {
    // The log uses empty strings for NULL; directory markers remain literal values.
    if raw.is_empty() {
        return ScalarValue::try_new_null(field_dt)
            .map_err(|e| DeltaTableError::generic(format!("Failed to create null scalar: {e}")));
    }
    ScalarConverter::string_to_arrow_scalar_value(raw, field_dt)
        .map_err(|e| DeltaTableError::generic(format!("Failed to parse partition value: {e}")))
}

pub fn parse_optional_partition_value(
    raw: Option<&str>,
    field_dt: &ArrowDataType,
) -> DeltaResultLocal<ScalarValue> {
    match raw {
        Some(raw) => parse_partition_value(raw, field_dt),
        None => ScalarValue::try_new_null(field_dt)
            .map_err(|e| DeltaTableError::generic(format!("Failed to create null scalar: {e}"))),
    }
}

/// Build a `ScalarValue` from an Arrow array at the given index, returning `None` for nulls.
///
/// Returns `None` if the value is null or if extraction fails.
pub fn scalar_from_array_opt(arr: &dyn Array, index: usize) -> Option<ScalarValue> {
    if arr.len() <= index || arr.is_null(index) {
        return None;
    }
    ScalarValue::try_from_array(arr, index).ok()
}

/// Convert a `ScalarValue` to an `Arc<dyn Array>` suitable for use as a partition column.
pub fn scalar_value_to_array(
    value: &ScalarValue,
    len: usize,
) -> DeltaResultLocal<Arc<dyn datafusion::arrow::array::Array>> {
    value
        .to_array_of_size(len)
        .map_err(|e| DeltaTableError::generic(format!("Failed to convert scalar to array: {e}")))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::datatypes::{DataType as ArrowDataType, i256};
    use datafusion::common::ScalarValue;

    use super::{
        NULL_PARTITION_VALUE_DATA_PATH, ScalarExt, parse_optional_partition_value,
        parse_partition_value,
    };

    #[test]
    fn incomplete_required_struct_statistics_return_error() {
        let required_int_struct = ArrowDataType::Struct(
            vec![datafusion::arrow::datatypes::Field::new(
                "id",
                ArrowDataType::Int32,
                false,
            )]
            .into(),
        );
        let stats = crate::spec::ColumnValueStat::Column(Default::default());
        assert!(
            super::ScalarConverter::column_value_stat_to_arrow_scalar_value(
                &stats,
                &required_int_struct,
            )
            .is_err()
        );

        let binary_struct = ArrowDataType::Struct(
            vec![datafusion::arrow::datatypes::Field::new(
                "metadata",
                ArrowDataType::Binary,
                false,
            )]
            .into(),
        );
        assert_eq!(
            super::ScalarConverter::column_value_stat_to_arrow_scalar_value(&stats, &binary_struct)
                .ok(),
            Some(None)
        );
    }

    #[test]
    fn test_parse_partition_value_preserves_hive_default_partition_string() {
        #[expect(clippy::expect_used)]
        let value = parse_partition_value(NULL_PARTITION_VALUE_DATA_PATH, &ArrowDataType::Utf8)
            .expect("partition value should parse");

        assert_eq!(
            value,
            ScalarValue::Utf8(Some(NULL_PARTITION_VALUE_DATA_PATH.to_string()))
        );
    }

    #[test]
    fn test_parse_optional_partition_value_none_returns_typed_null() {
        #[expect(clippy::expect_used)]
        let value = parse_optional_partition_value(None, &ArrowDataType::Utf8)
            .expect("partition value should parse");

        assert_eq!(value, ScalarValue::Utf8(None));
    }

    /// Decimal values of every width are written as Delta-Spark writes them (plain, with one sign)
    /// and parse back.
    #[test]
    fn decimal_partition_values_round_trip() {
        fn check(value: ScalarValue, expected: &str) {
            let data_type = value.data_type();
            assert_eq!(value.serialize(), expected, "{data_type}");
            assert_eq!(
                parse_partition_value(expected, &data_type).ok(),
                Some(value),
                "{expected} as {data_type}"
            );
        }

        const MAX_DECIMAL38: i128 = 10_i128.pow(38) - 1;
        for (precision, scale, bits, expected) in [
            (5, 2, -125, "-1.25"),
            (5, 2, 250, "2.50"),
            (5, 2, 0, "0.00"),
            (5, 2, -1, "-0.01"),
            (9, 3, -12_500, "-12.500"),
            (9, 3, -7_000, "-7.000"),
            (9, 0, -999_999_999, "-999999999"),
        ] {
            check(
                ScalarValue::Decimal32(Some(bits), precision, scale),
                expected,
            );
        }
        for (precision, scale, bits, expected) in [
            (5, 2, -125, "-1.25"),
            (5, 2, -1, "-0.01"),
            (18, 6, -1, "-0.000001"),
            (18, 4, -123_456_789_012_345_678, "-12345678901234.5678"),
        ] {
            check(
                ScalarValue::Decimal64(Some(bits), precision, scale),
                expected,
            );
        }
        for (precision, scale, bits, expected) in [
            (5, 2, -125, "-1.25"),
            (5, 2, 250, "2.50"),
            (5, 2, 0, "0.00"),
            (10, 3, -1, "-0.001"),
            (10, 3, -12_500, "-12.500"),
            (10, 3, -7_000, "-7.000"),
            (18, 4, -123_456_789_012_345_678, "-12345678901234.5678"),
            (
                38,
                0,
                MAX_DECIMAL38,
                "99999999999999999999999999999999999999",
            ),
            (
                38,
                0,
                -MAX_DECIMAL38,
                "-99999999999999999999999999999999999999",
            ),
            (
                38,
                2,
                -MAX_DECIMAL38,
                "-999999999999999999999999999999999999.99",
            ),
            (38, 38, -1, "-0.00000000000000000000000000000000000001"),
        ] {
            check(
                ScalarValue::Decimal128(Some(bits), precision, scale),
                expected,
            );
            check(
                ScalarValue::Decimal256(Some(i256::from_i128(bits)), precision, scale),
                expected,
            );
        }
        assert_eq!(
            ScalarValue::Decimal128(Some(-42), 38, i8::MIN).serialize(),
            format!("-42{}", "0".repeat(128))
        );
        assert_eq!(
            ScalarValue::Decimal128(Some(-5), 38, 40).serialize(),
            format!("-0.{}5", "0".repeat(39))
        );
    }
}
