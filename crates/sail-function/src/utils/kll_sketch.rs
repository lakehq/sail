// SPDX-License-Identifier: Apache-2.0

//! Shared logic for the Spark KLL sketch functions (`kll_sketch_agg_*`, `kll_merge_agg_*`,
//! `kll_sketch_*_*`), backed by the Apache DataSketches KLL sketch.
//!
//! Each function exists in three variants for the item types `bigint`, `float` and `double`.
//! The sketch bytes use the DataSketches binary format, so they are interchangeable with the
//! sketches produced by Spark.

use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, Float32Array, Float64Array, Int64Array, PrimitiveArray};
use arrow::compute::cast;
use arrow::datatypes::{DataType, Float32Type, Float64Type, Int64Type};
use datafusion_common::{DataFusionError, Result, exec_err};
use datasketches::common::SearchCriteria;
use datasketches::kll::{KllFloat, KllSketch};

pub const DEFAULT_K: i32 = 200;
pub const MIN_K: i32 = 8;
pub const MAX_K: i32 = 65535;

/// The item type of a KLL function variant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KllKind {
    Bigint,
    Float,
    Double,
}

impl KllKind {
    /// The suffix of the function names, such as `bigint` in `kll_sketch_agg_bigint`.
    pub fn suffix(&self) -> &'static str {
        match self {
            KllKind::Bigint => "bigint",
            KllKind::Float => "float",
            KllKind::Double => "double",
        }
    }

    /// Splits a function name such as `kll_sketch_agg_bigint` into the prefix and the kind.
    pub fn split_name(name: &str) -> Option<(&str, KllKind)> {
        [KllKind::Bigint, KllKind::Float, KllKind::Double]
            .into_iter()
            .find_map(|kind| {
                name.strip_suffix(kind.suffix())
                    .and_then(|rest| rest.strip_suffix('_'))
                    .map(|prefix| (prefix, kind))
            })
    }

    /// The type of the items that the sketch stores and the quantile function returns.
    pub fn value_type(&self) -> DataType {
        match self {
            KllKind::Bigint => DataType::Int64,
            KllKind::Float => DataType::Float32,
            KllKind::Double => DataType::Float64,
        }
    }

    /// Whether `kll_sketch_agg_*` and `kll_sketch_get_rank_*` of this variant accept the type.
    pub fn accepts(&self, data_type: &DataType) -> bool {
        match self {
            KllKind::Bigint => matches!(
                data_type,
                DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            ),
            KllKind::Float => matches!(data_type, DataType::Float32),
            KllKind::Double => matches!(data_type, DataType::Float32 | DataType::Float64),
        }
    }
}

/// The error that Spark raises for bytes that are not a valid KLL sketch.
fn invalid_input(function: &str, _reason: impl std::fmt::Display) -> DataFusionError {
    DataFusionError::Execution(format!(
        "[KLL_INVALID_INPUT_SKETCH_BUFFER] Invalid call to `{function}`; only valid KLL sketch \
         buffers are supported as inputs (such as those produced by the `kll_sketch_agg` \
         function). SQLSTATE: 22000"
    ))
}

/// Reads the item count from sketch bytes of any item type.
pub fn count_from_bytes(bytes: &[u8], function: &str) -> Result<u64> {
    if bytes.len() < 8 || bytes[2] != 15 || !(1..=2).contains(&bytes[1]) {
        return Err(invalid_input(function, "bad header"));
    }
    let flags = bytes[3];
    if flags & 1 != 0 {
        return Ok(0);
    }
    if flags & 4 != 0 {
        return Ok(1);
    }
    match bytes.get(8..16) {
        Some(n) => Ok(u64::from_le_bytes(n.try_into().unwrap_or_default())),
        None => Err(invalid_input(function, "truncated")),
    }
}

/// Validates the `k` argument.
pub fn validate_k(k: i32, function: &str) -> Result<u16> {
    if !(MIN_K..=MAX_K).contains(&k) {
        return exec_err!(
            "[KLL_SKETCH_K_OUT_OF_RANGE] For function `{function}`, the k parameter must be \
             between {MIN_K} and {MAX_K} (inclusive), but got {k}."
        );
    }
    Ok(u16::try_from(k).unwrap_or(u16::MAX))
}

/// An item that a quantile query returns.
#[derive(Debug, Clone, Copy)]
pub enum KllItem {
    Long(i64),
    Float(f32),
    Double(f64),
}

/// Builds an array of the quantile items. All items must be of the given kind.
pub fn items_to_array(kind: KllKind, items: &[Option<KllItem>]) -> ArrayRef {
    match kind {
        KllKind::Bigint => Arc::new(Int64Array::from_iter(items.iter().map(|i| match i {
            Some(KllItem::Long(v)) => Some(*v),
            _ => None,
        }))),
        KllKind::Float => Arc::new(Float32Array::from_iter(items.iter().map(|i| match i {
            Some(KllItem::Float(v)) => Some(*v),
            _ => None,
        }))),
        KllKind::Double => Arc::new(Float64Array::from_iter(items.iter().map(|i| match i {
            Some(KllItem::Double(v)) => Some(*v),
            _ => None,
        }))),
    }
}

/// A KLL sketch of one of the supported item types.
#[derive(Debug, Clone)]
pub enum KllAny {
    Long(KllSketch<i64>),
    Float(KllSketch<KllFloat<f32>>),
    Double(KllSketch<KllFloat<f64>>),
}

impl KllAny {
    pub fn new(kind: KllKind, k: u16) -> Result<Self> {
        let error = |e: datasketches::error::Error| DataFusionError::Execution(e.to_string());
        Ok(match kind {
            KllKind::Bigint => KllAny::Long(KllSketch::new(k).map_err(error)?),
            KllKind::Float => KllAny::Float(KllSketch::new(k).map_err(error)?),
            KllKind::Double => KllAny::Double(KllSketch::new(k).map_err(error)?),
        })
    }

    pub fn from_bytes(kind: KllKind, bytes: &[u8], function: &str) -> Result<Self> {
        let error = |e: datasketches::error::Error| invalid_input(function, e);
        Ok(match kind {
            KllKind::Bigint => KllAny::Long(KllSketch::deserialize(bytes).map_err(error)?),
            KllKind::Float => KllAny::Float(KllSketch::deserialize(bytes).map_err(error)?),
            KllKind::Double => KllAny::Double(KllSketch::deserialize(bytes).map_err(error)?),
        })
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        match self {
            KllAny::Long(s) => s.serialize(),
            KllAny::Float(s) => s.serialize(),
            KllAny::Double(s) => s.serialize(),
        }
    }

    pub fn n(&self) -> u64 {
        match self {
            KllAny::Long(s) => s.total_weight(),
            KllAny::Float(s) => s.total_weight(),
            KllAny::Double(s) => s.total_weight(),
        }
    }

    pub fn k(&self) -> u16 {
        match self {
            KllAny::Long(s) => s.k(),
            KllAny::Float(s) => s.k(),
            KllAny::Double(s) => s.k(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.n() == 0
    }

    pub fn size(&self) -> usize {
        std::mem::size_of::<Self>()
            + match self {
                KllAny::Long(s) => s.estimated_size(),
                KllAny::Float(s) => s.estimated_size(),
                KllAny::Double(s) => s.estimated_size(),
            }
    }

    /// Adds the non-null values of the array. NaN values are ignored, as in DataSketches.
    pub fn update_array(&mut self, array: &ArrayRef) -> Result<()> {
        match self {
            KllAny::Long(sketch) => {
                let array = cast(array, &DataType::Int64)?;
                let array: &PrimitiveArray<Int64Type> = array.as_primitive();
                array.iter().flatten().for_each(|v| sketch.update(v));
            }
            KllAny::Float(sketch) => {
                let array = cast(array, &DataType::Float32)?;
                let array: &PrimitiveArray<Float32Type> = array.as_primitive();
                for v in array.iter().flatten() {
                    if let Ok(v) = KllFloat::<f32>::new(v) {
                        sketch.update(v);
                    }
                }
            }
            KllAny::Double(sketch) => {
                let array = cast(array, &DataType::Float64)?;
                let array: &PrimitiveArray<Float64Type> = array.as_primitive();
                for v in array.iter().flatten() {
                    if let Ok(v) = KllFloat::<f64>::new(v) {
                        sketch.update(v);
                    }
                }
            }
        }
        Ok(())
    }

    /// Merges `other` into this sketch. The sketch keeps its own `k`.
    pub fn merge(&mut self, other: &KllAny, function: &str) -> Result<()> {
        match (self, other) {
            (KllAny::Long(a), KllAny::Long(b)) => a.merge(b),
            (KllAny::Float(a), KllAny::Float(b)) => a.merge(b),
            (KllAny::Double(a), KllAny::Double(b)) => a.merge(b),
            _ => {
                return exec_err!(
                    "[KLL_SKETCH_INCOMPATIBLE_MERGE] For function {function}, cannot merge KLL \
                     sketches: the sketches have different item types"
                );
            }
        }
        Ok(())
    }

    /// Quantile and rank queries are errors on an empty sketch, as in Spark.
    pub fn require_non_empty(&self, function: &str) -> Result<()> {
        if self.is_empty() {
            return Err(invalid_input(function, "empty sketch"));
        }
        Ok(())
    }

    /// The quantile for a normalized rank in `[0.0, 1.0]`.
    pub fn quantile(&self, rank: f64, function: &str) -> Result<KllItem> {
        if !rank.is_nan() && !(0.0..=1.0).contains(&rank) {
            return exec_err!(
                "[KLL_SKETCH_INVALID_QUANTILE_RANGE] For function `{function}`, the quantile \
                 value must be between 0.0 and 1.0 (inclusive). SQLSTATE: 22003"
            );
        }
        let rank = if rank.is_nan() { 0.0 } else { rank };
        if self.is_empty() {
            return Err(invalid_input(
                function,
                "the operation is undefined for an empty sketch",
            ));
        }
        let error = |e: datasketches::error::Error| invalid_input(function, e);
        let missing = || invalid_input(function, "the sketch has no quantile");
        Ok(match self {
            KllAny::Long(s) => KllItem::Long(
                s.quantile(rank, SearchCriteria::Inclusive)
                    .map_err(error)?
                    .ok_or_else(missing)?,
            ),
            KllAny::Float(s) => KllItem::Float(
                s.quantile(rank, SearchCriteria::Inclusive)
                    .map_err(error)?
                    .ok_or_else(missing)?
                    .into_inner(),
            ),
            KllAny::Double(s) => KllItem::Double(
                s.quantile(rank, SearchCriteria::Inclusive)
                    .map_err(error)?
                    .ok_or_else(missing)?
                    .into_inner(),
            ),
        })
    }

    /// The normalized rank of a value (the fraction of values less than or equal to it).
    pub fn rank(&self, item: KllItem, function: &str) -> Result<f64> {
        let rank = match (self, item) {
            (KllAny::Long(s), KllItem::Long(v)) => s.rank(&v, SearchCriteria::Inclusive),
            (KllAny::Float(s), KllItem::Float(v)) => KllFloat::<f32>::new(v)
                .ok()
                .and_then(|v| s.rank(&v, SearchCriteria::Inclusive)),
            (KllAny::Double(s), KllItem::Double(v)) => KllFloat::<f64>::new(v)
                .ok()
                .and_then(|v| s.rank(&v, SearchCriteria::Inclusive)),
            _ => None,
        };
        match rank {
            Some(rank) => Ok(rank),
            None if self.is_empty() => Err(invalid_input(
                function,
                "the operation is undefined for an empty sketch",
            )),
            None => Err(invalid_input(function, "the value has no rank")),
        }
    }

    /// The summary of the sketch, in the format of Spark's `kll_sketch_to_string_*`.
    pub fn summary(&self) -> String {
        let (name, item_bytes, min, max) = match self {
            KllAny::Long(s) => (
                "KllKllLongsSketch",
                8,
                s.min_item().map(ToString::to_string),
                s.max_item().map(ToString::to_string),
            ),
            KllAny::Float(s) => (
                "KllKllFloatsSketch",
                4,
                s.min_item().map(|v| java_double(f64::from(v.into_inner()))),
                s.max_item().map(|v| java_double(f64::from(v.into_inner()))),
            ),
            KllAny::Double(s) => (
                "KllKllDoublesSketch",
                8,
                s.min_item().map(|v| java_double(v.into_inner())),
                s.max_item().map(|v| java_double(v.into_inner())),
            ),
        };
        let (retained, estimation, epsilon, epsilon_pmf, min_k) = match self {
            KllAny::Long(s) => (
                s.num_retained(),
                s.is_estimation_mode(),
                s.normalized_rank_error(),
                s.normalized_pmf_error(),
                s.min_k(),
            ),
            KllAny::Float(s) => (
                s.num_retained(),
                s.is_estimation_mode(),
                s.normalized_rank_error(),
                s.normalized_pmf_error(),
                s.min_k(),
            ),
            KllAny::Double(s) => (
                s.num_retained(),
                s.is_estimation_mode(),
                s.normalized_rank_error(),
                s.normalized_pmf_error(),
                s.min_k(),
            ),
        };
        let bytes = self.to_bytes();
        let levels = if bytes.len() > 18 && bytes[3] & 5 == 0 {
            usize::from(bytes[18]).max(1)
        } else {
            1
        };
        let level_zero_sorted = bytes.get(3).is_some_and(|f| f & 2 != 0);
        let capacity = total_capacity(self.k(), levels);
        let updatable = 20 + (levels + 1) * 4 + 2 * item_bytes + capacity * item_bytes;
        let nan = || "NaN".to_string();
        format!(
            "\r\n### {name} Summary:\r\n   K                      : {}\r\n   \
             Dynamic min K          : {min_k}\r\n   M                      : 8\r\n   \
             N                      : {}\r\n   Epsilon                : {:.3}%\r\n   \
             Epsilon PMF            : {:.3}%\r\n   Empty                  : {}\r\n   \
             Estimation Mode        : {estimation}\r\n   Levels                 : {levels}\r\n   \
             Level 0 Sorted         : {level_zero_sorted}\r\n   \
             Capacity Items         : {capacity}\r\n   Retained Items         : {retained}\r\n   \
             Free Space             : {}\r\n   ReadOnly               : false\r\n   \
             Updatable Storage Bytes: {updatable}\r\n   Compact Storage Bytes  : {}\r\n   \
             Min Item               : {}\r\n   Max Item               : {}\r\n\
             ### End sketch summary\r\n",
            self.k(),
            self.n(),
            epsilon * 100.0,
            epsilon_pmf * 100.0,
            self.is_empty(),
            capacity.saturating_sub(retained),
            bytes.len(),
            min.unwrap_or_else(nan),
            max.unwrap_or_else(nan),
        )
    }
}

/// Formats a floating point number like Java's `Double.toString` for common magnitudes.
fn java_double(v: f64) -> String {
    if v.is_nan() {
        "NaN".to_string()
    } else if v.is_infinite() {
        if v > 0.0 { "Infinity" } else { "-Infinity" }.to_string()
    } else if v.fract() == 0.0 && v.abs() < 1e7 {
        format!("{v:.1}")
    } else {
        v.to_string()
    }
}

/// The total number of items the sketch can hold for a number of levels (with `m = 8`).
fn total_capacity(k: u16, levels: usize) -> usize {
    (0..levels)
        .map(|h| {
            let depth = (levels - h - 1).min(30) as u32;
            let tmp = ((u128::from(k) * 2) << depth) / 3u128.pow(depth);
            usize::try_from((tmp + 1) >> 1).unwrap_or(usize::MAX).max(8)
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn longs(values: &[i64]) -> ArrayRef {
        Arc::new(Int64Array::from(values.to_vec()))
    }

    #[test]
    fn test_round_trip_and_queries() -> Result<()> {
        let mut sketch = KllAny::new(KllKind::Bigint, 200)?;
        sketch.update_array(&longs(&[1, 2, 3, 4, 5]))?;
        let bytes = sketch.to_bytes();
        let sketch = KllAny::from_bytes(KllKind::Bigint, &bytes, "test")?;
        assert_eq!(sketch.n(), 5);
        assert!(matches!(sketch.quantile(0.0, "test")?, KllItem::Long(1)));
        assert!(matches!(sketch.quantile(1.0, "test")?, KllItem::Long(5)));
        assert!((sketch.rank(KllItem::Long(3), "test")? - 0.6).abs() < 1e-9);
        assert!(sketch.summary().contains("N                      : 5"));
        Ok(())
    }

    #[test]
    fn test_float_nan_is_ignored() -> Result<()> {
        let mut sketch = KllAny::new(KllKind::Double, 200)?;
        let values: ArrayRef = Arc::new(Float64Array::from(vec![1.0, f64::NAN, 2.0]));
        sketch.update_array(&values)?;
        assert_eq!(sketch.n(), 2);
        Ok(())
    }

    #[test]
    fn test_merge_and_errors() -> Result<()> {
        let mut a = KllAny::new(KllKind::Bigint, 200)?;
        a.update_array(&longs(&[1, 2]))?;
        let mut b = KllAny::new(KllKind::Bigint, 100)?;
        b.update_array(&longs(&[3]))?;
        a.merge(&b, "test")?;
        assert_eq!(a.n(), 3);
        assert_eq!(a.k(), 200);
        assert!(a.quantile(1.5, "test").is_err());
        let empty = KllAny::new(KllKind::Bigint, 200)?;
        assert!(empty.quantile(0.5, "test").is_err());
        assert!(KllAny::from_bytes(KllKind::Bigint, &[1, 2, 3], "test").is_err());
        assert!(validate_k(7, "test").is_err());
        assert!(validate_k(65536, "test").is_err());
        assert_eq!(validate_k(8, "test")?, 8);
        Ok(())
    }

    /// Bytes produced by Spark 4.1.4 for `kll_sketch_agg_double` over 1.5, 2.5, 3.5.
    const SPARK_DOUBLE: &str = "05010f00c80008000300000000000000c8000100c5000000000000000000f83f0000000000000c40000000000000f83f00000000000004400000000000000c40";

    #[test]
    fn test_spark_bytes_interop() -> Result<()> {
        let bytes: Vec<u8> = (0..SPARK_DOUBLE.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&SPARK_DOUBLE[i..i + 2], 16).unwrap_or_default())
            .collect();
        let sketch = KllAny::from_bytes(KllKind::Double, &bytes, "f")?;
        assert_eq!(sketch.n(), 3);
        assert!(matches!(sketch.quantile(0.5, "f")?, KllItem::Double(v) if v == 2.5));
        assert!((sketch.rank(KllItem::Double(2.5), "f")? - 2.0 / 3.0).abs() < 1e-12);
        let mut ours = KllAny::new(KllKind::Double, 200)?;
        ours.update_array(&(Arc::new(Float64Array::from(vec![1.5, 2.5, 3.5])) as ArrayRef))?;
        // Same header and size as Spark. The stored item order may differ, which is still valid.
        let ours_bytes = ours.to_bytes();
        assert_eq!(ours_bytes.len(), bytes.len());
        assert_eq!(ours_bytes[..32], bytes[..32]);
        let reread = KllAny::from_bytes(KllKind::Double, &ours_bytes, "f")?;
        assert!(matches!(reread.quantile(0.5, "f")?, KllItem::Double(v) if v == 2.5));
        Ok(())
    }

    #[test]
    fn test_count_from_bytes_any_kind() -> Result<()> {
        let mut sketch = KllAny::new(KllKind::Double, 200)?;
        sketch.update_array(&(Arc::new(Float64Array::from(vec![1.5, 2.5, 3.5])) as ArrayRef))?;
        let bytes = sketch.to_bytes();
        assert_eq!(count_from_bytes(&bytes, "f")?, 3);
        assert!(count_from_bytes(&[1, 2], "f").is_err());
        Ok(())
    }

    #[test]
    fn test_summary_matches_spark() -> Result<()> {
        let mut sketch = KllAny::new(KllKind::Bigint, 200)?;
        sketch.update_array(&longs(&[1, 2, 3, 4, 5]))?;
        let expected = "\r\n### KllKllLongsSketch Summary:\r\n   K                      : 200\r\n   Dynamic min K          : 200\r\n   M                      : 8\r\n   N                      : 5\r\n   Epsilon                : 1.329%\r\n   Epsilon PMF            : 1.652%\r\n   Empty                  : false\r\n   Estimation Mode        : false\r\n   Levels                 : 1\r\n   Level 0 Sorted         : false\r\n   Capacity Items         : 200\r\n   Retained Items         : 5\r\n   Free Space             : 195\r\n   ReadOnly               : false\r\n   Updatable Storage Bytes: 1644\r\n   Compact Storage Bytes  : 80\r\n   Min Item               : 1\r\n   Max Item               : 5\r\n### End sketch summary\r\n";
        assert_eq!(sketch.summary(), expected);
        let empty = KllAny::new(KllKind::Double, 200)?.summary();
        assert!(empty.contains("Empty                  : true"));
        assert!(empty.contains("Compact Storage Bytes  : 8\r\n"));
        assert!(empty.contains("Min Item               : NaN"));
        Ok(())
    }

    #[test]
    fn test_kind_accepts() {
        assert!(KllKind::Bigint.accepts(&DataType::Int8));
        assert!(!KllKind::Bigint.accepts(&DataType::Float64));
        assert!(KllKind::Double.accepts(&DataType::Float32));
        assert!(!KllKind::Float.accepts(&DataType::Float64));
    }
}
