// SPDX-License-Identifier: Apache-2.0

//! Shared logic for `approx_top_k`, `approx_top_k_accumulate`, `approx_top_k_combine` and
//! `approx_top_k_estimate`.
//!
//! The functions are backed by the Apache DataSketches frequent items sketch. The sketch
//! library can serialize `i64` and `String` items only, so every supported input type is
//! mapped to one of the two representations:
//!
//! - integer-like types (boolean, integers, date, timestamp) and floating point types are
//!   stored as `i64` (floating point values are stored as their bit pattern, with NaN and
//!   negative zero normalized);
//! - strings are stored as `String`, and decimals as the decimal string of the unscaled value.
//!
//! The item type is kept in the state struct (`itemDataType`) so that the result can be
//! converted back to the original type.
//!
//! The binary `sketch` field of the state is a Sail-specific encoding: a small header with the
//! item representation, `maxItemsTracked` and the null count, followed by the serialized
//! DataSketches sketch. It is not byte-compatible with the state produced by Spark.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Date32Array, Decimal128Array,
    Float32Array, Float64Array, Int8Array, Int16Array, Int32Array, Int64Array, ListArray,
    StringArray, StructArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
use arrow::buffer::{NullBuffer, OffsetBuffer};
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Field, FieldRef, Fields, Float32Type, Float64Type,
    Int8Type, Int16Type, Int32Type, Int64Type, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::{DataFusionError, Result, ScalarValue, exec_err};
use datasketches::frequencies::{ErrorType, FrequentItemsSketch};

pub const DEFAULT_K: i32 = 5;
pub const DEFAULT_MAX_ITEMS_TRACKED: i32 = 10_000;
pub const MAX_ITEMS_TRACKED_LIMIT: i32 = 1_000_000;

const STATE_SKETCH: &str = "sketch";
const STATE_MAX_ITEMS_TRACKED: &str = "maxItemsTracked";
const STATE_ITEM_DATA_TYPE: &str = "itemDataType";
const STATE_ITEM_DATA_TYPE_DDL: &str = "itemDataTypeDDL";

const MAGIC: &[u8; 4] = b"SATK";
const VERSION: u8 = 1;
const HEADER_LEN: usize = 4 + 1 + 1 + 4 + 8 + 2;

/// How the items of a sketch are stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ItemRepr {
    Int,
    Str,
}

/// A sketch item. The variant order defines the tie-breaking order of the results.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Item {
    Int(i64),
    Str(String),
}

/// One row of the result: the item (`None` for the null item) and its estimated count.
pub type TopKRow = (Option<Item>, u64);

fn sketch_error(error: impl std::fmt::Display) -> DataFusionError {
    DataFusionError::Execution(format!("approx_top_k: {error}"))
}

// ---------------------------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------------------------

/// Returns the type of the items for the given input type, or an error if the input type is
/// not supported. String types are normalized to `Utf8`.
pub fn item_type(input: &DataType) -> Result<DataType> {
    match input {
        DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64
        | DataType::Date32
        | DataType::Timestamp(_, _)
        | DataType::Decimal128(_, _) => Ok(input.clone()),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(DataType::Utf8),
        other => exec_err!("approx_top_k does not support input type {other}"),
    }
}

pub fn item_repr(item_type: &DataType) -> ItemRepr {
    match item_type {
        DataType::Utf8 | DataType::Decimal128(_, _) => ItemRepr::Str,
        _ => ItemRepr::Int,
    }
}

/// The Spark SQL name of the item type, stored in the state as `itemDataTypeDDL`.
fn item_type_ddl(item_type: &DataType) -> String {
    match item_type {
        DataType::Boolean => "boolean".to_string(),
        DataType::Int8 => "tinyint".to_string(),
        DataType::Int16 => "smallint".to_string(),
        DataType::Int32 => "int".to_string(),
        DataType::Int64 => "bigint".to_string(),
        DataType::Float32 => "float".to_string(),
        DataType::Float64 => "double".to_string(),
        DataType::Date32 => "date".to_string(),
        DataType::Timestamp(_, Some(_)) => "timestamp".to_string(),
        DataType::Timestamp(_, None) => "timestamp_ntz".to_string(),
        DataType::Decimal128(p, s) => format!("decimal({p},{s})"),
        _ => "string".to_string(),
    }
}

fn result_struct_fields(item_type: &DataType) -> Fields {
    Fields::from(vec![
        Field::new("item", item_type.clone(), true),
        Field::new("count", DataType::Int64, false),
    ])
}

/// The result type of `approx_top_k` and `approx_top_k_estimate`:
/// `array<struct<item: T, count: bigint>>` with non-null elements.
pub fn result_data_type(item_type: &DataType) -> DataType {
    DataType::List(Arc::new(Field::new(
        "item",
        DataType::Struct(result_struct_fields(item_type)),
        false,
    )))
}

/// Extracts the item type from a result type built by [`result_data_type`].
pub fn item_type_from_result(result: &DataType) -> Result<DataType> {
    if let DataType::List(field) = result
        && let DataType::Struct(fields) = field.data_type()
        && let Some(item) = fields.first()
    {
        return Ok(item.data_type().clone());
    }
    exec_err!("approx_top_k: unexpected result type {result}")
}

fn state_struct_fields(item_type: &DataType) -> Fields {
    Fields::from(vec![
        Field::new(STATE_SKETCH, DataType::Binary, false),
        Field::new(STATE_MAX_ITEMS_TRACKED, DataType::Int32, false),
        Field::new(STATE_ITEM_DATA_TYPE, item_type.clone(), true),
        Field::new(STATE_ITEM_DATA_TYPE_DDL, DataType::Utf8, false),
    ])
}

/// The type of the sketch state returned by `approx_top_k_accumulate` and
/// `approx_top_k_combine`.
pub fn state_data_type(item_type: &DataType) -> DataType {
    DataType::Struct(state_struct_fields(item_type))
}

/// Checks that the type is a sketch state struct and returns the item type.
pub fn item_type_from_state(state: &DataType) -> Result<DataType> {
    if let DataType::Struct(fields) = state
        && fields.len() == 4
        && fields[0].name() == STATE_SKETCH
        && fields[0].data_type() == &DataType::Binary
        && fields[1].name() == STATE_MAX_ITEMS_TRACKED
        && fields[1].data_type() == &DataType::Int32
        && fields[2].name() == STATE_ITEM_DATA_TYPE
        && fields[3].name() == STATE_ITEM_DATA_TYPE_DDL
    {
        return item_type(fields[2].data_type());
    }
    exec_err!(
        "approx_top_k requires a sketch state produced by approx_top_k_accumulate or \
         approx_top_k_combine, got {state}"
    )
}

// ---------------------------------------------------------------------------------------------
// Argument validation
// ---------------------------------------------------------------------------------------------

/// Reads a constant integer argument.
pub fn integer_literal(value: &ScalarValue, function: &str, argument: &str) -> Result<i32> {
    match value {
        ScalarValue::Int32(Some(v)) => Ok(*v),
        ScalarValue::Int64(Some(v)) => i32::try_from(*v).map_err(|_| {
            DataFusionError::Execution(format!("{function}: {argument} is out of range: {v}"))
        }),
        value if value.is_null() => {
            exec_err!("{function}: {argument} must not be NULL")
        }
        value => exec_err!(
            "{function}: {argument} must be an integer literal, got {}",
            value.data_type()
        ),
    }
}

pub fn validate_k(k: i32, function: &str) -> Result<()> {
    if k <= 0 {
        return exec_err!("{function}: k must be positive, got {k}");
    }
    Ok(())
}

/// Validates `maxItemsTracked`. When `k` is given, it must not exceed `maxItemsTracked`.
pub fn validate_max_items_tracked(
    max_items_tracked: i32,
    k: Option<i32>,
    function: &str,
) -> Result<()> {
    if max_items_tracked <= 0 {
        return exec_err!("{function}: maxItemsTracked must be positive, got {max_items_tracked}");
    }
    if max_items_tracked > MAX_ITEMS_TRACKED_LIMIT {
        return exec_err!(
            "{function}: maxItemsTracked must be at most {MAX_ITEMS_TRACKED_LIMIT}, \
             got {max_items_tracked}"
        );
    }
    if let Some(k) = k
        && max_items_tracked < k
    {
        return exec_err!(
            "{function}: maxItemsTracked ({max_items_tracked}) must not be less than k ({k})"
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// The sketch
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum Inner {
    Int(FrequentItemsSketch<i64>),
    Str(FrequentItemsSketch<String>),
}

/// A frequent items sketch together with the null count and `maxItemsTracked`.
///
/// Null values are not stored in the sketch. They are counted separately and reported as one
/// item with a null value.
#[derive(Debug, Clone)]
pub struct TopKSketch {
    inner: Inner,
    max_items_tracked: i32,
    null_count: u64,
    /// The original item type, used to reject sketches of a different type after the state
    /// has been cast (for example, widened by `UNION ALL`).
    item_tag: String,
}

impl TopKSketch {
    pub fn new(item_type: &DataType, max_items_tracked: i32) -> Result<Self> {
        validate_max_items_tracked(max_items_tracked, None, "approx_top_k")?;
        // The sketch requires a power of two for the size of its internal map, and keeps at
        // most 75% of the map size as items. Like Spark, round up `maxItemsTracked / 0.75`
        // so that `maxItemsTracked` distinct items fit.
        let capacity = usize::try_from(max_items_tracked)
            .map_err(sketch_error)?
            .saturating_mul(4)
            .div_ceil(3);
        let map_size = capacity.next_power_of_two().max(8);
        let repr = item_repr(item_type);
        let inner = match repr {
            ItemRepr::Int => Inner::Int(FrequentItemsSketch::new(map_size).map_err(sketch_error)?),
            ItemRepr::Str => Inner::Str(FrequentItemsSketch::new(map_size).map_err(sketch_error)?),
        };
        Ok(Self {
            inner,
            max_items_tracked,
            null_count: 0,
            item_tag: item_type.to_string(),
        })
    }

    /// Whether the sketch has seen no value at all.
    pub fn is_empty(&self) -> bool {
        self.null_count == 0
            && match &self.inner {
                Inner::Int(s) => s.is_empty(),
                Inner::Str(s) => s.is_empty(),
            }
    }

    /// Changes `maxItemsTracked` of an empty sketch.
    pub fn resize_empty(&mut self, item_type: &DataType, max_items_tracked: i32) -> Result<()> {
        if !self.is_empty() {
            return exec_err!("approx_top_k: cannot resize a sketch that has items");
        }
        *self = Self::new(item_type, max_items_tracked)?;
        Ok(())
    }

    pub fn repr(&self) -> ItemRepr {
        match self.inner {
            Inner::Int(_) => ItemRepr::Int,
            Inner::Str(_) => ItemRepr::Str,
        }
    }

    pub fn max_items_tracked(&self) -> i32 {
        self.max_items_tracked
    }

    #[cfg(test)]
    pub fn null_count(&self) -> u64 {
        self.null_count
    }

    pub fn size(&self) -> usize {
        std::mem::size_of::<Self>()
            + match &self.inner {
                Inner::Int(s) => s.estimated_size(),
                Inner::Str(s) => s.estimated_size(),
            }
    }

    /// Adds all values of the array to the sketch. The array type must be the item type
    /// (or a string type of the same kind).
    pub fn update_array(&mut self, array: &ArrayRef) -> Result<()> {
        let Self {
            inner, null_count, ..
        } = self;
        match inner {
            Inner::Int(sketch) => {
                for value in int_values(array)? {
                    match value {
                        Some(value) => sketch.update(value),
                        None => *null_count += 1,
                    }
                }
            }
            Inner::Str(sketch) => {
                for_each_str(array, |value| match value {
                    Some(value) => sketch.update_ref(value),
                    None => *null_count += 1,
                })?;
            }
        }
        Ok(())
    }

    /// Merges another sketch into this one. The items must have the same representation.
    pub fn merge(&mut self, other: &TopKSketch) -> Result<()> {
        if self.item_tag != other.item_tag {
            return exec_err!(
                "approx_top_k: cannot merge sketches with different item types ({} and {})",
                self.item_tag,
                other.item_tag
            );
        }
        match (&mut self.inner, &other.inner) {
            (Inner::Int(a), Inner::Int(b)) => a.merge(b),
            (Inner::Str(a), Inner::Str(b)) => a.merge(b),
            _ => {
                return exec_err!("approx_top_k: cannot merge sketches with different item types");
            }
        }
        self.null_count += other.null_count;
        Ok(())
    }

    /// Returns the `k` most frequent items in descending order of the estimated count.
    ///
    /// Items with the same count are ordered by the item value so the result is deterministic.
    /// The null item is placed after the items with the same count.
    pub fn top_k(&self, k: usize) -> Vec<TopKRow> {
        let mut rows: Vec<(Item, u64)> = match &self.inner {
            Inner::Int(s) => s
                .frequent_items(ErrorType::NoFalsePositives)
                .into_iter()
                .map(|r| (Item::Int(*r.item()), r.estimate()))
                .collect(),
            Inner::Str(s) => s
                .frequent_items(ErrorType::NoFalsePositives)
                .into_iter()
                .map(|r| (Item::Str(r.item().clone()), r.estimate()))
                .collect(),
        };
        rows.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        let mut rows: Vec<TopKRow> = rows.into_iter().map(|(i, c)| (Some(i), c)).collect();
        if self.null_count > 0 {
            let position = rows
                .iter()
                .position(|(_, count)| *count < self.null_count)
                .unwrap_or(rows.len());
            rows.insert(position, (None, self.null_count));
        }
        rows.truncate(k);
        rows
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let sketch = match &self.inner {
            Inner::Int(s) => s.serialize(),
            Inner::Str(s) => s.serialize(),
        };
        let mut bytes = Vec::with_capacity(HEADER_LEN + self.item_tag.len() + sketch.len());
        bytes.extend_from_slice(MAGIC);
        bytes.push(VERSION);
        bytes.push(match self.repr() {
            ItemRepr::Int => 0,
            ItemRepr::Str => 1,
        });
        bytes.extend_from_slice(&self.max_items_tracked.to_le_bytes());
        bytes.extend_from_slice(&self.null_count.to_le_bytes());
        let tag = self.item_tag.as_bytes();
        bytes.extend_from_slice(&u16::try_from(tag.len()).unwrap_or(u16::MAX).to_le_bytes());
        bytes.extend_from_slice(tag);
        bytes.extend_from_slice(&sketch);
        bytes
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < HEADER_LEN || &bytes[..4] != MAGIC {
            return exec_err!("approx_top_k: the sketch state is invalid");
        }
        if bytes[4] != VERSION {
            return exec_err!(
                "approx_top_k: unsupported sketch state version {}",
                bytes[4]
            );
        }
        let (Ok(max_items_bytes), Ok(null_count_bytes)) =
            (bytes[6..10].try_into(), bytes[10..18].try_into())
        else {
            return exec_err!("approx_top_k: the sketch state is invalid");
        };
        let max_items_tracked = i32::from_le_bytes(max_items_bytes);
        let null_count = u64::from_le_bytes(null_count_bytes);
        validate_max_items_tracked(max_items_tracked, None, "approx_top_k")?;
        let Ok(tag_len_bytes) = bytes[18..20].try_into() else {
            return exec_err!("approx_top_k: the sketch state is invalid");
        };
        let tag_len = usize::from(u16::from_le_bytes(tag_len_bytes));
        if bytes.len() < HEADER_LEN + tag_len {
            return exec_err!("approx_top_k: the sketch state is invalid");
        }
        let item_tag = String::from_utf8(bytes[HEADER_LEN..HEADER_LEN + tag_len].to_vec())
            .map_err(|_| sketch_error("the sketch state is invalid"))?;
        let payload = &bytes[HEADER_LEN + tag_len..];
        let inner = match bytes[5] {
            0 => Inner::Int(FrequentItemsSketch::deserialize(payload).map_err(sketch_error)?),
            1 => Inner::Str(FrequentItemsSketch::deserialize(payload).map_err(sketch_error)?),
            repr => return exec_err!("approx_top_k: unknown item representation {repr}"),
        };
        Ok(Self {
            inner,
            max_items_tracked,
            null_count,
            item_tag,
        })
    }

    /// Checks that the sketch was built for the given item type.
    pub fn check_item_type(&self, item_type: &DataType) -> Result<()> {
        if self.item_tag != item_type.to_string() {
            return exec_err!(
                "approx_top_k: the sketch state was built for items of type {}, \
                 but the state has type {item_type}",
                self.item_tag
            );
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------
// Reading items from arrays
// ---------------------------------------------------------------------------------------------

fn normalize_f32(value: f32) -> i64 {
    let value = if value.is_nan() {
        f32::NAN
    } else if value == 0.0 {
        0.0
    } else {
        value
    };
    i64::from(value.to_bits())
}

fn normalize_f64(value: f64) -> i64 {
    let value = if value.is_nan() {
        f64::NAN
    } else if value == 0.0 {
        0.0
    } else {
        value
    };
    value.to_bits() as i64
}

fn int_values(array: &ArrayRef) -> Result<Vec<Option<i64>>> {
    Ok(match array.data_type() {
        DataType::Boolean => array
            .as_boolean()
            .iter()
            .map(|v| v.map(i64::from))
            .collect(),
        DataType::Int8 => array
            .as_primitive::<Int8Type>()
            .iter()
            .map(|v| v.map(i64::from))
            .collect(),
        DataType::Int16 => array
            .as_primitive::<Int16Type>()
            .iter()
            .map(|v| v.map(i64::from))
            .collect(),
        DataType::Int32 => array
            .as_primitive::<Int32Type>()
            .iter()
            .map(|v| v.map(i64::from))
            .collect(),
        DataType::Int64 => array.as_primitive::<Int64Type>().iter().collect(),
        DataType::Date32 => array
            .as_primitive::<Date32Type>()
            .iter()
            .map(|v| v.map(i64::from))
            .collect(),
        DataType::Timestamp(TimeUnit::Second, _) => {
            array.as_primitive::<TimestampSecondType>().iter().collect()
        }
        DataType::Timestamp(TimeUnit::Millisecond, _) => array
            .as_primitive::<TimestampMillisecondType>()
            .iter()
            .collect(),
        DataType::Timestamp(TimeUnit::Microsecond, _) => array
            .as_primitive::<TimestampMicrosecondType>()
            .iter()
            .collect(),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => array
            .as_primitive::<TimestampNanosecondType>()
            .iter()
            .collect(),
        DataType::Float32 => array
            .as_primitive::<Float32Type>()
            .iter()
            .map(|v| v.map(normalize_f32))
            .collect(),
        DataType::Float64 => array
            .as_primitive::<Float64Type>()
            .iter()
            .map(|v| v.map(normalize_f64))
            .collect(),
        other => return exec_err!("approx_top_k does not support input type {other}"),
    })
}

fn for_each_str(array: &ArrayRef, mut f: impl FnMut(Option<&str>)) -> Result<()> {
    match array.data_type() {
        DataType::Utf8 => array.as_string::<i32>().iter().for_each(&mut f),
        DataType::LargeUtf8 => array.as_string::<i64>().iter().for_each(&mut f),
        DataType::Utf8View => array.as_string_view().iter().for_each(&mut f),
        DataType::Decimal128(_, _) => {
            for value in array.as_primitive::<Decimal128Type>().iter() {
                let text = value.map(|v| v.to_string());
                f(text.as_deref());
            }
        }
        other => return exec_err!("approx_top_k does not support input type {other}"),
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Building arrays
// ---------------------------------------------------------------------------------------------

fn as_int(item: &Item) -> Result<i64> {
    match item {
        Item::Int(v) => Ok(*v),
        Item::Str(_) => exec_err!("approx_top_k: expected an integer item"),
    }
}

fn as_str(item: &Item) -> Result<&str> {
    match item {
        Item::Str(v) => Ok(v),
        Item::Int(_) => exec_err!("approx_top_k: expected a string item"),
    }
}

fn items_to_array(item_type: &DataType, items: &[Option<&Item>]) -> Result<ArrayRef> {
    let ints = || -> Result<Vec<Option<i64>>> {
        items.iter().map(|i| i.map(as_int).transpose()).collect()
    };
    let strs = || -> Result<Vec<Option<&str>>> {
        items.iter().map(|i| i.map(as_str).transpose()).collect()
    };
    Ok(match item_type {
        DataType::Boolean => Arc::new(BooleanArray::from(
            ints()?
                .into_iter()
                .map(|v| v.map(|v| v != 0))
                .collect::<Vec<_>>(),
        )),
        DataType::Int8 => Arc::new(Int8Array::from(
            ints()?
                .into_iter()
                .map(|v| v.map(|v| v as i8))
                .collect::<Vec<_>>(),
        )),
        DataType::Int16 => Arc::new(Int16Array::from(
            ints()?
                .into_iter()
                .map(|v| v.map(|v| v as i16))
                .collect::<Vec<_>>(),
        )),
        DataType::Int32 => Arc::new(Int32Array::from(
            ints()?
                .into_iter()
                .map(|v| v.map(|v| v as i32))
                .collect::<Vec<_>>(),
        )),
        DataType::Int64 => Arc::new(Int64Array::from(ints()?)),
        DataType::Date32 => Arc::new(Date32Array::from(
            ints()?
                .into_iter()
                .map(|v| v.map(|v| v as i32))
                .collect::<Vec<_>>(),
        )),
        DataType::Timestamp(unit, tz) => match unit {
            TimeUnit::Second => {
                Arc::new(TimestampSecondArray::from(ints()?).with_timezone_opt(tz.clone()))
            }
            TimeUnit::Millisecond => {
                Arc::new(TimestampMillisecondArray::from(ints()?).with_timezone_opt(tz.clone()))
            }
            TimeUnit::Microsecond => {
                Arc::new(TimestampMicrosecondArray::from(ints()?).with_timezone_opt(tz.clone()))
            }
            TimeUnit::Nanosecond => {
                Arc::new(TimestampNanosecondArray::from(ints()?).with_timezone_opt(tz.clone()))
            }
        },
        DataType::Float32 => Arc::new(Float32Array::from(
            ints()?
                .into_iter()
                .map(|v| v.map(|v| f32::from_bits(v as u32)))
                .collect::<Vec<_>>(),
        )),
        DataType::Float64 => Arc::new(Float64Array::from(
            ints()?
                .into_iter()
                .map(|v| v.map(|v| f64::from_bits(v as u64)))
                .collect::<Vec<_>>(),
        )),
        DataType::Decimal128(precision, scale) => {
            let values = strs()?
                .into_iter()
                .map(|v| {
                    v.map(|v| {
                        v.parse::<i128>().map_err(|_| {
                            DataFusionError::Execution(format!(
                                "approx_top_k: invalid decimal item {v}"
                            ))
                        })
                    })
                    .transpose()
                })
                .collect::<Result<Vec<_>>>()?;
            Arc::new(
                Decimal128Array::from(values)
                    .with_precision_and_scale(*precision, *scale)
                    .map_err(|e| DataFusionError::ArrowError(Box::new(e), None))?,
            )
        }
        DataType::Utf8 => Arc::new(StringArray::from(strs()?)),
        other => return exec_err!("approx_top_k does not support item type {other}"),
    })
}

/// Builds a list array with one entry per row. A `None` row is a null list.
pub fn build_result_array(item_type: &DataType, rows: &[Option<Vec<TopKRow>>]) -> Result<ArrayRef> {
    let mut lengths = Vec::with_capacity(rows.len());
    let mut valid = Vec::with_capacity(rows.len());
    let mut items: Vec<Option<&Item>> = vec![];
    let mut counts: Vec<i64> = vec![];
    for row in rows {
        match row {
            Some(row) => {
                valid.push(true);
                lengths.push(row.len());
                for (item, count) in row {
                    items.push(item.as_ref());
                    counts.push(i64::try_from(*count).unwrap_or(i64::MAX));
                }
            }
            None => {
                valid.push(false);
                lengths.push(0);
            }
        }
    }
    let fields = result_struct_fields(item_type);
    let values = StructArray::try_new(
        fields.clone(),
        vec![
            items_to_array(item_type, &items)?,
            Arc::new(Int64Array::from(counts)),
        ],
        None,
    )?;
    let field: FieldRef = Arc::new(Field::new("item", DataType::Struct(fields), false));
    Ok(Arc::new(ListArray::try_new(
        field,
        OffsetBuffer::from_lengths(lengths),
        Arc::new(values),
        Some(NullBuffer::from(valid)),
    )?))
}

/// Builds a state struct array with one entry per row. A `None` row is a null struct.
pub fn build_state_array(
    item_type: &DataType,
    sketches: &[Option<&TopKSketch>],
) -> Result<ArrayRef> {
    let mut bytes = Vec::with_capacity(sketches.len());
    let mut max_items = Vec::with_capacity(sketches.len());
    let mut valid = Vec::with_capacity(sketches.len());
    for sketch in sketches {
        match sketch {
            Some(sketch) => {
                valid.push(true);
                bytes.push(sketch.to_bytes());
                max_items.push(sketch.max_items_tracked());
            }
            None => {
                valid.push(false);
                bytes.push(vec![]);
                max_items.push(0);
            }
        }
    }
    let n = sketches.len();
    let ddl = item_type_ddl(item_type);
    let columns: Vec<ArrayRef> = vec![
        Arc::new(BinaryArray::from_iter_values(bytes)),
        Arc::new(Int32Array::from(max_items)),
        arrow::array::new_null_array(item_type, n),
        Arc::new(StringArray::from(vec![ddl; n])),
    ];
    Ok(Arc::new(StructArray::try_new(
        state_struct_fields(item_type),
        columns,
        Some(NullBuffer::from(valid)),
    )?))
}

/// Reads the sketches of a state struct array one at a time, so that callers can process and
/// drop each sketch before the next one is decoded. A null row gives `None`. Each sketch must
/// have been built for the item type of the state.
pub fn read_state_array(
    array: &ArrayRef,
) -> Result<impl Iterator<Item = Result<Option<TopKSketch>>> + '_> {
    let item_type = item_type_from_state(array.data_type())?;
    let Some(state) = array.as_struct_opt() else {
        return exec_err!(
            "approx_top_k requires a sketch state, got {}",
            array.data_type()
        );
    };
    let Some(sketch) = state.column(0).as_binary_opt::<i32>() else {
        return exec_err!("approx_top_k: the sketch state is invalid");
    };
    Ok((0..state.len()).map(move |row| {
        if state.is_null(row) || sketch.is_null(row) {
            Ok(None)
        } else {
            let sketch = TopKSketch::from_bytes(sketch.value(row))?;
            sketch.check_item_type(&item_type)?;
            Ok(Some(sketch))
        }
    }))
}

/// Reads the sketches of a binary array, as produced by the partial aggregation state, one at
/// a time.
pub fn read_binary_array(
    array: &ArrayRef,
) -> Result<impl Iterator<Item = Result<Option<TopKSketch>>> + '_> {
    let Some(array) = array.as_binary_opt::<i32>() else {
        return exec_err!(
            "approx_top_k: expected a binary state, got {}",
            array.data_type()
        );
    };
    Ok((0..array.len()).map(|row| {
        if array.is_null(row) {
            Ok(None)
        } else {
            TopKSketch::from_bytes(array.value(row)).map(Some)
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ints(values: &[Option<i64>]) -> ArrayRef {
        Arc::new(Int64Array::from(values.to_vec()))
    }

    #[test]
    fn test_top_k_counts_and_order() -> Result<()> {
        let mut sketch = TopKSketch::new(&DataType::Int64, 10_000)?;
        sketch.update_array(&ints(&[
            Some(0),
            Some(0),
            Some(1),
            Some(1),
            Some(2),
            Some(3),
            Some(4),
            Some(4),
        ]))?;
        let rows = sketch.top_k(5);
        // ties are ordered by item value
        assert_eq!(
            rows,
            vec![
                (Some(Item::Int(0)), 2),
                (Some(Item::Int(1)), 2),
                (Some(Item::Int(4)), 2),
                (Some(Item::Int(2)), 1),
                (Some(Item::Int(3)), 1),
            ]
        );
        assert_eq!(sketch.top_k(2).len(), 2);
        Ok(())
    }

    #[test]
    fn test_nulls_are_counted_as_an_item() -> Result<()> {
        let mut sketch = TopKSketch::new(&DataType::Int64, 100)?;
        sketch.update_array(&ints(&[Some(1), Some(1), None, None, None, Some(2)]))?;
        let rows = sketch.top_k(5);
        assert_eq!(
            rows,
            vec![(None, 3), (Some(Item::Int(1)), 2), (Some(Item::Int(2)), 1)]
        );
        // the null item is placed after items with an equal count
        let mut sketch = TopKSketch::new(&DataType::Int64, 100)?;
        sketch.update_array(&ints(&[Some(1), Some(1), None, None]))?;
        assert_eq!(sketch.top_k(5), vec![(Some(Item::Int(1)), 2), (None, 2)]);
        Ok(())
    }

    #[test]
    fn test_empty_sketch() -> Result<()> {
        let sketch = TopKSketch::new(&DataType::Utf8, 100)?;
        assert!(sketch.top_k(5).is_empty());
        Ok(())
    }

    #[test]
    fn test_serialize_round_trip_and_merge() -> Result<()> {
        let mut a = TopKSketch::new(&DataType::Utf8, 100)?;
        let mut b = TopKSketch::new(&DataType::Utf8, 100)?;
        let strings =
            |values: &[Option<&str>]| -> ArrayRef { Arc::new(StringArray::from(values.to_vec())) };
        a.update_array(&strings(&[Some("a"), Some("b"), Some("b"), None]))?;
        b.update_array(&strings(&[Some("b"), Some("c"), None]))?;
        let a = TopKSketch::from_bytes(&a.to_bytes())?;
        let b = TopKSketch::from_bytes(&b.to_bytes())?;
        let mut merged = a.clone();
        merged.merge(&b)?;
        assert_eq!(merged.null_count(), 2);
        assert_eq!(
            merged.top_k(3),
            vec![
                (Some(Item::Str("b".to_string())), 3),
                (None, 2),
                (Some(Item::Str("a".to_string())), 1),
            ]
        );
        Ok(())
    }

    #[test]
    fn test_invalid_state_bytes() {
        assert!(TopKSketch::from_bytes(b"").is_err());
        assert!(TopKSketch::from_bytes(&[0u8; 32]).is_err());
    }

    #[test]
    fn test_merge_different_representations_fails() -> Result<()> {
        let mut a = TopKSketch::new(&DataType::Int64, 100)?;
        let b = TopKSketch::new(&DataType::Utf8, 100)?;
        assert!(a.merge(&b).is_err());
        Ok(())
    }

    #[test]
    fn test_validation() {
        assert!(validate_k(1, "f").is_ok());
        assert!(validate_k(0, "f").is_err());
        assert!(validate_max_items_tracked(10, Some(10), "f").is_ok());
        assert!(validate_max_items_tracked(9, Some(10), "f").is_err());
        assert!(validate_max_items_tracked(0, None, "f").is_err());
        assert!(validate_max_items_tracked(MAX_ITEMS_TRACKED_LIMIT + 1, None, "f").is_err());
        assert!(item_type(&DataType::Binary).is_err());
        assert_eq!(item_type(&DataType::LargeUtf8).ok(), Some(DataType::Utf8));
    }
}
