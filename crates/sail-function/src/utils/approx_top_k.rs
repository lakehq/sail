// SPDX-License-Identifier: Apache-2.0

//! Shared logic for `approx_top_k`, `approx_top_k_accumulate`, `approx_top_k_combine` and
//! `approx_top_k_estimate`.
//!
//! The functions are backed by the Apache DataSketches frequent items sketch. The sketch
//! library can serialize `i64` and `String` items only, so every supported input type is
//! mapped to one of the two representations:
//!
//! - integer-like types (boolean, integers, date, timestamp) and floating point types are
//!   stored as `i64` (floating point values are stored as their bit pattern, with all NaN
//!   values normalized to one; `0.0` and `-0.0` stay distinct, as in Spark);
//! - strings are stored as `String`, and decimals as the decimal string of the unscaled value.
//!
//! The item type is kept in the state struct (`itemDataType`) so that the result can be
//! converted back to the original type.
//!
//! The binary `sketch` field of the state is a Sail-specific encoding: a small header with the
//! item representation, `maxItemsTracked` and the null count, followed by the serialized
//! DataSketches sketch. It is not byte-compatible with the state produced by Spark.

use std::cmp::Ordering;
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
use datasketches::frequencies::{ErrorType, FrequentItemsSketch, Row};

pub const DEFAULT_K: i32 = 5;
pub const DEFAULT_MAX_ITEMS_TRACKED: i32 = 10_000;
pub const MAX_ITEMS_TRACKED_LIMIT: i32 = 1_000_000;

/// The number of entries of the internal map for `maxItemsTracked`. The sketch requires a power
/// of two and keeps at most 75% of the map size as items. Like Spark, round up
/// `maxItemsTracked / 0.75` so that `maxItemsTracked` distinct items fit.
const fn map_size_for(max_items_tracked: usize) -> usize {
    let size = max_items_tracked
        .saturating_mul(4)
        .div_ceil(3)
        .next_power_of_two();
    if size < 8 { 8 } else { size }
}

/// The largest map size (as a power of two) a state may declare. A state is user data (it is a
/// binary column), and the sketch allocates from the map size in the state, so a larger size
/// is rejected before the state is decoded.
const MAX_LG_MAP_SIZE: u32 = map_size_for(MAX_ITEMS_TRACKED_LIMIT as usize).trailing_zeros();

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

/// The Spark SQL name of the item type, such as `INT` or `DECIMAL(10,2)`.
fn sql_type_name(item_type: &DataType) -> String {
    match item_type {
        DataType::Boolean => "BOOLEAN".to_string(),
        DataType::Int8 => "TINYINT".to_string(),
        DataType::Int16 => "SMALLINT".to_string(),
        DataType::Int32 => "INT".to_string(),
        DataType::Int64 => "BIGINT".to_string(),
        DataType::Float32 => "FLOAT".to_string(),
        DataType::Float64 => "DOUBLE".to_string(),
        DataType::Date32 => "DATE".to_string(),
        DataType::Timestamp(_, Some(_)) => "TIMESTAMP".to_string(),
        DataType::Timestamp(_, None) => "TIMESTAMP_NTZ".to_string(),
        DataType::Decimal128(p, s) => format!("DECIMAL({p},{s})"),
        _ => "STRING".to_string(),
    }
}

/// The private tag of the items, stored in the sketch state. It is the SQL type name, plus the
/// time unit of a timestamp that is not in microseconds (the unit of Spark), because the stored
/// values are in that unit and casting the state to another unit does not rescale them.
fn item_tag_for(item_type: &DataType) -> String {
    let name = sql_type_name(item_type);
    match item_type {
        DataType::Timestamp(TimeUnit::Second, _) => format!("{name}[s]"),
        DataType::Timestamp(TimeUnit::Millisecond, _) => format!("{name}[ms]"),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => format!("{name}[ns]"),
        _ => name,
    }
}

/// The field declaration of the items, stored in the state as `itemDataTypeDDL`. Spark writes
/// `item INT NOT NULL`; the declaration of a string item is lower case, as in Spark.
fn item_type_ddl(item_type: &DataType) -> String {
    match item_type {
        DataType::Utf8 => "item string not null".to_string(),
        other => format!("item {} NOT NULL", sql_type_name(other)),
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

// The errors below use the error classes and the messages of Spark, which reports all of them
// for `approx_top_k`, whichever function was called.

fn non_positive_argument(name: &str, value: i32) -> DataFusionError {
    DataFusionError::Execution(format!(
        "[APPROX_TOP_K_NON_POSITIVE_ARG] The value of `{name}` in `approx_top_k` must be a \
         positive integer, but got {value}. SQLSTATE: 22023"
    ))
}

pub fn validate_k(k: i32) -> Result<()> {
    if k <= 0 {
        return Err(non_positive_argument("k", k));
    }
    Ok(())
}

/// Checks that `k` does not exceed `maxItemsTracked`.
pub fn validate_k_within_capacity(k: i32, max_items_tracked: i32) -> Result<()> {
    if max_items_tracked < k {
        return Err(DataFusionError::Execution(format!(
            "[APPROX_TOP_K_MAX_ITEMS_TRACKED_LESS_THAN_K] The max items tracked \
             `maxItemsTracked`({max_items_tracked}) of `approx_top_k` should be greater than or \
             equal to `k`({k}). SQLSTATE: 22023"
        )));
    }
    Ok(())
}

/// Validates `maxItemsTracked`. When `k` is given, it must not exceed `maxItemsTracked`.
pub fn validate_max_items_tracked(max_items_tracked: i32, k: Option<i32>) -> Result<()> {
    if max_items_tracked <= 0 {
        return Err(non_positive_argument("maxItemsTracked", max_items_tracked));
    }
    if max_items_tracked > MAX_ITEMS_TRACKED_LIMIT {
        return Err(DataFusionError::Execution(format!(
            "[APPROX_TOP_K_MAX_ITEMS_TRACKED_EXCEEDS_LIMIT] The max items tracked \
             `maxItemsTracked`({max_items_tracked}) of `approx_top_k` should be less than or \
             equal to {MAX_ITEMS_TRACKED_LIMIT}. SQLSTATE: 22023"
        )));
    }
    if let Some(k) = k {
        validate_k_within_capacity(k, max_items_tracked)?;
    }
    Ok(())
}

/// The error for combining sketches that have different values of `maxItemsTracked`.
pub fn sketch_size_mismatch(left: i32, right: i32) -> DataFusionError {
    DataFusionError::Execution(format!(
        "[APPROX_TOP_K_SKETCH_SIZE_NOT_MATCH] Combining approx_top_k sketches of different \
         sizes is not allowed. Found sketches of size {left} and {right}. SQLSTATE: 42846"
    ))
}

fn sketch_type_mismatch(left: &str, right: &str) -> DataFusionError {
    DataFusionError::Execution(format!(
        "[APPROX_TOP_K_SKETCH_TYPE_NOT_MATCH] Combining approx_top_k sketches of different \
         types is not allowed. Found sketches of type \"{left}\" and \"{right}\". \
         SQLSTATE: 42846"
    ))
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
    /// The total length of the string keys passed to the sketch, and the length of the longest
    /// one. The sketch does not report the heap memory of its string keys, so they bound it.
    key_bytes: u64,
    max_key_len: usize,
}

impl TopKSketch {
    pub fn new(item_type: &DataType, max_items_tracked: i32) -> Result<Self> {
        Self::with_map_items(item_type, max_items_tracked, max_items_tracked)
    }

    /// Creates an empty sketch that merges other sketches when `maxItemsTracked` is not given.
    /// `max_items_tracked` is the size of the input sketches, which is reported in the result,
    /// but the merged items are not limited to it: the input sketches may track different
    /// items, and the merge must not discard the items that they tracked exactly.
    pub fn for_merge(item_type: &DataType, max_items_tracked: i32) -> Result<Self> {
        Self::with_map_items(item_type, max_items_tracked, MAX_ITEMS_TRACKED_LIMIT)
    }

    fn with_map_items(
        item_type: &DataType,
        max_items_tracked: i32,
        map_items: i32,
    ) -> Result<Self> {
        validate_max_items_tracked(max_items_tracked, None)?;
        let map_size = map_size_for(usize::try_from(map_items).map_err(sketch_error)?);
        let repr = item_repr(item_type);
        let inner = match repr {
            ItemRepr::Int => Inner::Int(FrequentItemsSketch::new(map_size).map_err(sketch_error)?),
            ItemRepr::Str => Inner::Str(FrequentItemsSketch::new(map_size).map_err(sketch_error)?),
        };
        Ok(Self {
            inner,
            max_items_tracked,
            null_count: 0,
            item_tag: item_tag_for(item_type),
            key_bytes: 0,
            max_key_len: 0,
        })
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
                Inner::Str(s) => {
                    // The heap buffers of the retained keys: at most the total length of the
                    // keys seen, and at most the longest key for each retained item.
                    let retained = u64::try_from(s.num_retained()).unwrap_or(u64::MAX);
                    let longest = u64::try_from(self.max_key_len).unwrap_or(u64::MAX);
                    let heap = self.key_bytes.min(retained.saturating_mul(longest));
                    s.estimated_size()
                        .saturating_add(usize::try_from(heap).unwrap_or(usize::MAX))
                }
            }
    }

    /// Adds all values of the array to the sketch. The array type must be the item type
    /// (or a string type of the same kind).
    pub fn update_array(&mut self, array: &ArrayRef) -> Result<()> {
        let Self {
            inner,
            null_count,
            key_bytes,
            max_key_len,
            ..
        } = self;
        match inner {
            Inner::Int(sketch) => update_ints(sketch, null_count, array)?,
            Inner::Str(sketch) => {
                for_each_str(array, |value| match value {
                    Some(value) => {
                        *key_bytes = key_bytes.saturating_add(value.len() as u64);
                        *max_key_len = (*max_key_len).max(value.len());
                        sketch.update_ref(value);
                    }
                    None => *null_count += 1,
                })?;
            }
        }
        Ok(())
    }

    /// Merges another sketch into this one. The items must have the same representation.
    pub fn merge(&mut self, other: &TopKSketch) -> Result<()> {
        if self.item_tag != other.item_tag {
            return Err(sketch_type_mismatch(&self.item_tag, &other.item_tag));
        }
        // The states can be combined repeatedly, so the counts are not bounded by the number of
        // input rows. Check them first: the sketch panics on an overflow of its total weight.
        let null_count = self
            .null_count
            .checked_add(other.null_count)
            .ok_or_else(|| sketch_error("the null count overflows while combining sketches"))?;
        let (own_weight, other_weight) = match (&self.inner, &other.inner) {
            (Inner::Int(a), Inner::Int(b)) => (a.total_weight(), b.total_weight()),
            (Inner::Str(a), Inner::Str(b)) => (a.total_weight(), b.total_weight()),
            _ => return Err(sketch_type_mismatch(&self.item_tag, &other.item_tag)),
        };
        if own_weight.checked_add(other_weight).is_none() {
            return exec_err!("approx_top_k: the item count overflows while combining sketches");
        }
        match (&mut self.inner, &other.inner) {
            (Inner::Int(a), Inner::Int(b)) => a.merge(b),
            (Inner::Str(a), Inner::Str(b)) => a.merge(b),
            _ => return Err(sketch_type_mismatch(&self.item_tag, &other.item_tag)),
        }
        self.null_count = null_count;
        self.key_bytes = self.key_bytes.saturating_add(other.key_bytes);
        self.max_key_len = self.max_key_len.max(other.max_key_len);
        Ok(())
    }

    /// Returns the `k` most frequent items in descending order of the estimated count.
    ///
    /// Items with the same count are ordered by the value of the item (numerically for decimal
    /// and floating-point items), so the result is deterministic. Spark does not define the
    /// order of items with the same count. The null item is placed after the items with the
    /// same count.
    ///
    /// The rows are ranked and truncated first, and only the selected items are copied.
    pub fn top_k(&self, k: usize, item_type: &DataType) -> Vec<TopKRow> {
        match &self.inner {
            Inner::Int(s) => {
                let rows = s.frequent_items(ErrorType::NoFalsePositives);
                let order = rank(&rows, self.null_count, k, |a, b| {
                    compare_ints(item_type, *a, *b)
                });
                order
                    .into_iter()
                    .map(|(index, count)| (index.map(|i| Item::Int(*rows[i].item())), count))
                    .collect()
            }
            Inner::Str(s) => {
                let rows = s.frequent_items(ErrorType::NoFalsePositives);
                let order = rank(&rows, self.null_count, k, |a, b| {
                    compare_strings(item_type, a, b)
                });
                order
                    .into_iter()
                    .map(|(index, count)| (index.map(|i| Item::Str(rows[i].item().clone())), count))
                    .collect()
            }
        }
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
        validate_max_items_tracked(max_items_tracked, None)?;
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
        // The sketch allocates its map from the sizes in its own header, which `maxItemsTracked`
        // above does not bound. Check them before decoding the sketch.
        check_payload_map_sizes(payload)?;
        let (inner, key_bytes, max_key_len) = match bytes[5] {
            0 => (
                Inner::Int(FrequentItemsSketch::deserialize(payload).map_err(sketch_error)?),
                0,
                0,
            ),
            1 => {
                let sketch =
                    FrequentItemsSketch::<String>::deserialize(payload).map_err(sketch_error)?;
                let mut key_bytes = 0u64;
                let mut max_key_len = 0usize;
                for row in sketch.frequent_items_with_threshold(ErrorType::NoFalseNegatives, 0) {
                    key_bytes = key_bytes.saturating_add(row.item().len() as u64);
                    max_key_len = max_key_len.max(row.item().len());
                }
                (Inner::Str(sketch), key_bytes, max_key_len)
            }
            repr => return exec_err!("approx_top_k: unknown item representation {repr}"),
        };
        Ok(Self {
            inner,
            max_items_tracked,
            null_count,
            item_tag,
            key_bytes,
            max_key_len,
        })
    }

    /// Checks that the sketch was built for the given item type.
    pub fn check_item_type(&self, item_type: &DataType) -> Result<()> {
        let expected = item_tag_for(item_type);
        if self.item_tag != expected {
            return Err(sketch_type_mismatch(&self.item_tag, &expected));
        }
        Ok(())
    }
}

/// Checks the map sizes in the header of a serialized DataSketches frequent items sketch: the
/// maximum size is the byte at offset 3 and the current size is the byte at offset 4, both as
/// powers of two. A payload that is too short is left to the decoder to reject.
fn check_payload_map_sizes(payload: &[u8]) -> Result<()> {
    if let (Some(&lg_max), Some(&lg_cur)) = (payload.get(3), payload.get(4))
        && (u32::from(lg_max) > MAX_LG_MAP_SIZE || u32::from(lg_cur) > MAX_LG_MAP_SIZE)
    {
        return exec_err!(
            "approx_top_k: the sketch state is invalid: the map size 2^{} exceeds the limit 2^{}",
            lg_max.max(lg_cur),
            MAX_LG_MAP_SIZE
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Reading items from arrays
// ---------------------------------------------------------------------------------------------

// Spark counts items with `Double.equals` / `Float.equals`: all NaN bit patterns are one item,
// while `0.0` and `-0.0` are different items.
fn normalize_f32(value: f32) -> i64 {
    let value = if value.is_nan() { f32::NAN } else { value };
    i64::from(value.to_bits())
}

fn normalize_f64(value: f64) -> i64 {
    let value = if value.is_nan() { f64::NAN } else { value };
    value.to_bits() as i64
}

/// Adds the values of an integer-like or floating-point array to the sketch, reading the typed
/// Arrow iterator directly. Null values are counted.
fn update_ints(
    sketch: &mut FrequentItemsSketch<i64>,
    null_count: &mut u64,
    array: &ArrayRef,
) -> Result<()> {
    macro_rules! feed {
        ($arrow_type:ty, $to_item:expr) => {{
            let to_item = $to_item;
            for value in array.as_primitive::<$arrow_type>().iter() {
                match value {
                    Some(value) => sketch.update(to_item(value)),
                    None => *null_count += 1,
                }
            }
        }};
    }
    match array.data_type() {
        DataType::Boolean => {
            for value in array.as_boolean().iter() {
                match value {
                    Some(value) => sketch.update(i64::from(value)),
                    None => *null_count += 1,
                }
            }
        }
        DataType::Int8 => feed!(Int8Type, i64::from),
        DataType::Int16 => feed!(Int16Type, i64::from),
        DataType::Int32 => feed!(Int32Type, i64::from),
        DataType::Int64 => feed!(Int64Type, |v: i64| v),
        DataType::Date32 => feed!(Date32Type, i64::from),
        DataType::Timestamp(TimeUnit::Second, _) => feed!(TimestampSecondType, |v: i64| v),
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            feed!(TimestampMillisecondType, |v: i64| v)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            feed!(TimestampMicrosecondType, |v: i64| v)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            feed!(TimestampNanosecondType, |v: i64| v)
        }
        DataType::Float32 => feed!(Float32Type, normalize_f32),
        DataType::Float64 => feed!(Float64Type, normalize_f64),
        other => return exec_err!("approx_top_k does not support input type {other}"),
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Ranking
// ---------------------------------------------------------------------------------------------

/// Compares integer-represented items by their SQL value: floating-point items are stored as
/// their bit patterns, which do not preserve the numeric order.
fn compare_ints(item_type: &DataType, a: i64, b: i64) -> Ordering {
    match item_type {
        DataType::Float32 => f32::from_bits(a as u32).total_cmp(&f32::from_bits(b as u32)),
        DataType::Float64 => f64::from_bits(a as u64).total_cmp(&f64::from_bits(b as u64)),
        _ => a.cmp(&b),
    }
}

/// Compares string-represented items by their SQL value: decimal items are stored as the
/// decimal string of the unscaled value, and `"1000"` sorts before `"200"` as text.
fn compare_strings(item_type: &DataType, a: &str, b: &str) -> Ordering {
    if matches!(item_type, DataType::Decimal128(_, _))
        && let (Ok(a), Ok(b)) = (a.parse::<i128>(), b.parse::<i128>())
    {
        return a.cmp(&b);
    }
    a.cmp(b)
}

/// Ranks the rows of a sketch by estimated count, descending, then by item. The null item
/// (when `null_count` is positive) is placed after the items with an equal count.
///
/// Returns at most `k` entries of the row index (`None` for the null item) and the count. The
/// rows are not copied, so the caller can copy only the selected items.
fn rank<T>(
    rows: &[Row<T>],
    null_count: u64,
    k: usize,
    compare: impl Fn(&T, &T) -> Ordering,
) -> Vec<(Option<usize>, u64)> {
    let mut order: Vec<usize> = (0..rows.len()).collect();
    let by_rank = |&a: &usize, &b: &usize| {
        rows[b]
            .estimate()
            .cmp(&rows[a].estimate())
            .then_with(|| compare(rows[a].item(), rows[b].item()))
    };
    // Only the first `k` items are needed (the null item takes the place of one of them at
    // most), so select them first and sort only those.
    if k > 0 && k < order.len() {
        order.select_nth_unstable_by(k - 1, by_rank);
        order.truncate(k);
    }
    order.sort_by(by_rank);
    let mut ranked = Vec::with_capacity(k.min(order.len().saturating_add(1)));
    let mut null_pending = null_count > 0;
    for index in order {
        let count = rows[index].estimate();
        if null_pending && count < null_count {
            ranked.push((None, null_count));
            null_pending = false;
            if ranked.len() >= k {
                return ranked;
            }
        }
        ranked.push((Some(index), count));
        if ranked.len() >= k {
            return ranked;
        }
    }
    if null_pending {
        ranked.push((None, null_count));
    }
    ranked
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
                    counts.push(i64::try_from(*count).map_err(|_| {
                        sketch_error(format!("the count {count} does not fit into a BIGINT"))
                    })?);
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
        let rows = sketch.top_k(5, &DataType::Int64);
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
        assert_eq!(sketch.top_k(2, &DataType::Int64).len(), 2);
        Ok(())
    }

    #[test]
    fn test_nulls_are_counted_as_an_item() -> Result<()> {
        let mut sketch = TopKSketch::new(&DataType::Int64, 100)?;
        sketch.update_array(&ints(&[Some(1), Some(1), None, None, None, Some(2)]))?;
        let rows = sketch.top_k(5, &DataType::Int64);
        assert_eq!(
            rows,
            vec![(None, 3), (Some(Item::Int(1)), 2), (Some(Item::Int(2)), 1)]
        );
        // the null item is placed after items with an equal count
        let mut sketch = TopKSketch::new(&DataType::Int64, 100)?;
        sketch.update_array(&ints(&[Some(1), Some(1), None, None]))?;
        assert_eq!(
            sketch.top_k(5, &DataType::Int64),
            vec![(Some(Item::Int(1)), 2), (None, 2)]
        );
        Ok(())
    }

    #[test]
    fn test_empty_sketch() -> Result<()> {
        let sketch = TopKSketch::new(&DataType::Utf8, 100)?;
        assert!(sketch.top_k(5, &DataType::Utf8).is_empty());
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
            merged.top_k(3, &DataType::Utf8),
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
        assert!(validate_k(1).is_ok());
        assert!(validate_k(0).is_err());
        assert!(validate_max_items_tracked(10, Some(10)).is_ok());
        assert!(validate_max_items_tracked(9, Some(10)).is_err());
        assert!(validate_max_items_tracked(0, None).is_err());
        assert!(validate_max_items_tracked(MAX_ITEMS_TRACKED_LIMIT + 1, None).is_err());
        assert!(item_type(&DataType::Binary).is_err());
        assert_eq!(item_type(&DataType::LargeUtf8).ok(), Some(DataType::Utf8));
    }

    fn error_text<T>(result: Result<T>) -> String {
        match result {
            Ok(_) => "ok".to_string(),
            Err(e) => e.to_string(),
        }
    }

    #[test]
    fn test_errors_use_the_spark_error_classes() {
        assert!(error_text(validate_k(0)).contains("[APPROX_TOP_K_NON_POSITIVE_ARG]"));
        assert!(
            error_text(validate_max_items_tracked(-1, None))
                .contains("[APPROX_TOP_K_NON_POSITIVE_ARG]")
        );
        assert!(
            error_text(validate_max_items_tracked(4, Some(5)))
                .contains("[APPROX_TOP_K_MAX_ITEMS_TRACKED_LESS_THAN_K]")
        );
        assert!(
            error_text(validate_max_items_tracked(
                MAX_ITEMS_TRACKED_LIMIT + 1,
                None
            ))
            .contains("[APPROX_TOP_K_MAX_ITEMS_TRACKED_EXCEEDS_LIMIT]")
        );
        assert!(
            sketch_size_mismatch(20, 30)
                .to_string()
                .contains("Found sketches of size 20 and 30")
        );
    }

    #[test]
    fn test_merge_of_different_item_types_reports_sql_type_names() -> Result<()> {
        let mut a = TopKSketch::new(&DataType::Int32, 100)?;
        let b = TopKSketch::new(&DataType::Int64, 100)?;
        let text = error_text(a.merge(&b));
        assert!(
            text.contains("[APPROX_TOP_K_SKETCH_TYPE_NOT_MATCH]"),
            "{text}"
        );
        assert!(text.contains("\"INT\" and \"BIGINT\""), "{text}");
        // a state cast to another decimal type is rejected as well
        let sketch = TopKSketch::new(&DataType::Decimal128(10, 2), 100)?;
        assert!(sketch.check_item_type(&DataType::Decimal128(10, 2)).is_ok());
        let text = error_text(sketch.check_item_type(&DataType::Decimal128(11, 3)));
        assert!(
            text.contains("DECIMAL(10,2)") && text.contains("DECIMAL(11,3)"),
            "{text}"
        );
        Ok(())
    }

    #[test]
    fn test_item_type_declaration_follows_spark() {
        assert_eq!(item_type_ddl(&DataType::Int32), "item INT NOT NULL");
        assert_eq!(item_type_ddl(&DataType::Int64), "item BIGINT NOT NULL");
        assert_eq!(item_type_ddl(&DataType::Float64), "item DOUBLE NOT NULL");
        assert_eq!(
            item_type_ddl(&DataType::Decimal128(3, 2)),
            "item DECIMAL(3,2) NOT NULL"
        );
        assert_eq!(item_type_ddl(&DataType::Utf8), "item string not null");
        assert_eq!(item_type_ddl(&DataType::Date32), "item DATE NOT NULL");
    }

    #[test]
    fn test_state_exposes_the_item_type_declaration() -> Result<()> {
        let sketch = TopKSketch::new(&DataType::Decimal128(3, 2), 100)?;
        let state = build_state_array(&DataType::Decimal128(3, 2), &[Some(&sketch)])?;
        let state = state.as_struct();
        assert_eq!(
            state.column(3).as_string::<i32>().value(0),
            "item DECIMAL(3,2) NOT NULL"
        );
        Ok(())
    }

    #[test]
    fn test_decimal_ties_are_ordered_by_value() -> Result<()> {
        // as text, "1000" < "200", but 2.00 < 10.00
        let item_type = DataType::Decimal128(4, 2);
        let mut sketch = TopKSketch::new(&item_type, 100)?;
        let values: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(1000), Some(200), Some(300)])
                .with_precision_and_scale(4, 2)?,
        );
        sketch.update_array(&values)?;
        let rows = sketch.top_k(2, &item_type);
        assert_eq!(
            rows,
            vec![
                (Some(Item::Str("200".to_string())), 1),
                (Some(Item::Str("300".to_string())), 1),
            ]
        );
        Ok(())
    }

    #[test]
    fn test_float_ties_are_ordered_by_value() -> Result<()> {
        // the bit patterns of negative numbers sort after those of positive numbers
        let mut sketch = TopKSketch::new(&DataType::Float64, 100)?;
        let values: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(2.0),
            Some(-1.5),
            Some(-3.5),
            Some(100.0),
        ]));
        sketch.update_array(&values)?;
        let items: Vec<f64> = sketch
            .top_k(3, &DataType::Float64)
            .into_iter()
            .filter_map(|(item, _)| match item {
                Some(Item::Int(bits)) => Some(f64::from_bits(bits as u64)),
                _ => None,
            })
            .collect();
        assert_eq!(items, vec![-3.5, -1.5, 2.0]);
        Ok(())
    }

    #[test]
    fn test_tie_at_the_k_boundary_keeps_the_smallest_items() -> Result<()> {
        let mut sketch = TopKSketch::new(&DataType::Int64, 100)?;
        sketch.update_array(&ints(&[Some(5), Some(5), Some(9), Some(7), Some(8)]))?;
        let rows = sketch.top_k(3, &DataType::Int64);
        assert_eq!(
            rows,
            vec![
                (Some(Item::Int(5)), 2),
                (Some(Item::Int(7)), 1),
                (Some(Item::Int(8)), 1),
            ]
        );
        Ok(())
    }

    #[test]
    fn test_a_null_item_that_ranks_last_is_cut_by_k() -> Result<()> {
        let mut sketch = TopKSketch::new(&DataType::Int64, 100)?;
        sketch.update_array(&ints(&[Some(1), Some(1), Some(2), Some(2), None]))?;
        assert_eq!(sketch.top_k(2, &DataType::Int64).len(), 2);
        assert_eq!(sketch.top_k(3, &DataType::Int64).last(), Some(&(None, 1)));
        Ok(())
    }

    #[test]
    fn test_merge_checks_the_counts_for_overflow() -> Result<()> {
        let mut a = TopKSketch::new(&DataType::Int64, 100)?;
        let mut b = TopKSketch::new(&DataType::Int64, 100)?;
        a.null_count = u64::MAX;
        b.null_count = 1;
        let text = error_text(a.merge(&b));
        assert!(text.contains("overflow"), "{text}");
        // the failed merge leaves the sketch as it was
        assert_eq!(a.null_count, u64::MAX);
        // the total weight of the items is checked before the sketch panics
        if let (Inner::Int(x), Inner::Int(y)) = (&mut a.inner, &mut b.inner) {
            x.update_with_weight(1, u64::MAX / 2 + 1);
            y.update_with_weight(2, u64::MAX / 2 + 1);
        }
        a.null_count = 0;
        b.null_count = 0;
        let text = error_text(a.merge(&b));
        assert!(text.contains("overflow"), "{text}");
        Ok(())
    }

    #[test]
    fn test_map_size_holds_max_items_tracked_items() -> Result<()> {
        // `approx_top_k(v, 8, 8)` over eight distinct values must keep all of them
        let mut sketch = TopKSketch::new(&DataType::Int64, 8)?;
        sketch.update_array(&ints(&(1..=8).map(Some).collect::<Vec<_>>()))?;
        assert_eq!(sketch.top_k(8, &DataType::Int64).len(), 8);
        Ok(())
    }

    #[test]
    fn test_integer_update_streams_all_integer_types() -> Result<()> {
        for array in [
            Arc::new(Int8Array::from(vec![Some(1), Some(1), None])) as ArrayRef,
            Arc::new(Int16Array::from(vec![Some(1), Some(1), None])) as ArrayRef,
            Arc::new(Int32Array::from(vec![Some(1), Some(1), None])) as ArrayRef,
            Arc::new(Int64Array::from(vec![Some(1), Some(1), None])) as ArrayRef,
            Arc::new(Date32Array::from(vec![Some(1), Some(1), None])) as ArrayRef,
            Arc::new(BooleanArray::from(vec![Some(true), Some(true), None])) as ArrayRef,
        ] {
            let mut sketch = TopKSketch::new(array.data_type(), 100)?;
            sketch.update_array(&array)?;
            assert_eq!(sketch.null_count(), 1, "{}", array.data_type());
            let rows = sketch.top_k(5, array.data_type());
            assert_eq!(rows[0], (Some(Item::Int(1)), 2), "{}", array.data_type());
            assert_eq!(rows[1], (None, 1), "{}", array.data_type());
        }
        Ok(())
    }

    #[test]
    fn test_merge_without_max_items_tracked_keeps_items_of_both_inputs() -> Result<()> {
        let mut a = TopKSketch::new(&DataType::Int64, 6)?;
        let mut b = TopKSketch::new(&DataType::Int64, 6)?;
        a.update_array(&ints(&(1..=6).map(Some).collect::<Vec<_>>()))?;
        b.update_array(&ints(&(7..=12).map(Some).collect::<Vec<_>>()))?;
        // the merge map is not limited by the size of the inputs, but the result keeps it
        let mut merged = TopKSketch::for_merge(&DataType::Int64, 6)?;
        merged.merge(&a)?;
        merged.merge(&b)?;
        assert_eq!(merged.max_items_tracked(), 6);
        assert_eq!(merged.top_k(6, &DataType::Int64).len(), 6);
        assert_eq!(merged.top_k(12, &DataType::Int64).len(), 12);
        // a sketch limited to the input size can not hold the items of both inputs
        let mut limited = TopKSketch::new(&DataType::Int64, 6)?;
        limited.merge(&a)?;
        limited.merge(&b)?;
        assert!(limited.top_k(12, &DataType::Int64).len() < 12);
        Ok(())
    }

    #[test]
    fn test_state_with_an_oversized_map_is_rejected_before_decoding() -> Result<()> {
        let mut sketch = TopKSketch::new(&DataType::Int64, 100)?;
        sketch.update_array(&ints(&[Some(1), Some(2)]))?;
        let offset = HEADER_LEN + sketch.item_tag.len();
        for position in [3, 4] {
            let mut bytes = sketch.to_bytes();
            bytes[offset + position] = 30;
            let error = TopKSketch::from_bytes(&bytes)
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default();
            assert!(error.contains("exceeds the limit"), "{error}");
        }
        // the largest size of a valid sketch is accepted
        let sketch = TopKSketch::new(&DataType::Int64, MAX_ITEMS_TRACKED_LIMIT)?;
        TopKSketch::from_bytes(&sketch.to_bytes())?;
        Ok(())
    }

    #[test]
    fn test_timestamp_units_are_distinct_item_types() -> Result<()> {
        let millis = DataType::Timestamp(TimeUnit::Millisecond, None);
        let micros = DataType::Timestamp(TimeUnit::Microsecond, None);
        let sketch = TopKSketch::new(&millis, 100)?;
        sketch.check_item_type(&millis)?;
        assert!(sketch.check_item_type(&micros).is_err());
        // the microseconds of Spark keep the SQL name
        TopKSketch::new(&micros, 100)?.check_item_type(&micros)?;
        assert_eq!(item_type_ddl(&millis), "item TIMESTAMP_NTZ NOT NULL");
        Ok(())
    }

    #[test]
    fn test_count_that_does_not_fit_a_bigint_is_an_error() -> Result<()> {
        let row = |count| vec![Some(vec![(Some(Item::Int(1)), count)])];
        build_result_array(&DataType::Int64, &row(i64::MAX as u64))?;
        let error = build_result_array(&DataType::Int64, &row(i64::MAX as u64 + 1))
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(error.contains("does not fit into a BIGINT"), "{error}");
        Ok(())
    }

    #[test]
    fn test_size_includes_the_heap_memory_of_string_keys() -> Result<()> {
        let keys: Vec<String> = (0..3)
            .map(|i| format!("{i}{}", "x".repeat(10_000)))
            .collect();
        let values: Vec<Option<&str>> = keys.iter().map(|k| Some(k.as_str())).collect();
        let mut sketch = TopKSketch::new(&DataType::Utf8, 100)?;
        let empty_size = sketch.size();
        let array: ArrayRef = Arc::new(StringArray::from(values));
        sketch.update_array(&array)?;
        assert!(sketch.size() >= empty_size + 30_000, "{}", sketch.size());
        let decoded = TopKSketch::from_bytes(&sketch.to_bytes())?;
        assert!(decoded.size() >= empty_size + 30_000, "{}", decoded.size());
        Ok(())
    }

    #[test]
    fn test_selecting_the_best_k_equals_the_prefix_of_the_full_ranking() -> Result<()> {
        let mut values = vec![];
        for item in 0..20i64 {
            for _ in 0..(item % 5 + 1) {
                values.push(Some(item));
            }
        }
        values.extend([None, None, None]);
        let mut sketch = TopKSketch::new(&DataType::Int64, 100)?;
        sketch.update_array(&ints(&values))?;
        let all = sketch.top_k(100, &DataType::Int64);
        assert_eq!(all.len(), 21);
        for k in 1..=21 {
            assert_eq!(sketch.top_k(k, &DataType::Int64), all[..k], "k = {k}");
        }
        Ok(())
    }
}
