// SPDX-License-Identifier: Apache-2.0

//! Shared logic of the Spark tuple sketch functions (`tuple_*_double` and `tuple_*_integer`).
//!
//! A tuple sketch is a theta sketch that keeps a numeric summary next to every retained key. The
//! summary type is `DOUBLE` or `INT`, and a mode (`sum`, `min`, `max` or `alwaysone`) says how
//! summaries of the same key are combined.

use std::marker::PhantomData;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::compute::cast;
use arrow::datatypes::{
    DataType, Float32Type, Float64Type, Int32Type, Int64Type, UInt32Type, UInt64Type,
};
use datafusion_common::{DataFusionError, Result, exec_err};
use datasketches::codec::{SketchBytes, SketchSlice};
use datasketches::error::{Error, ErrorKind};
use datasketches::hash::value::{canonical_float, raw_bytes};
use datasketches::theta::CompactThetaSketch;
use datasketches::tuple::{
    CompactTupleSketch, SummaryCombinePolicy, SummaryPolicy, SummaryUpdatePolicy, TupleANotB,
    TupleIntersection, TupleSketch, TupleSketchBuilder, TupleSummaryValue, TupleUnionBuilder,
};

use crate::utils::theta_sketch::{DEFAULT_LG_NOM_ENTRIES, MAX_LG_NOM_ENTRIES, MIN_LG_NOM_ENTRIES};

pub(crate) const DEFAULT_LG: i32 = DEFAULT_LG_NOM_ENTRIES;
const MAX_THETA: u64 = i64::MAX as u64;
/// The canonical serialized empty tuple sketch.
const EMPTY_TUPLE_SKETCH: [u8; 8] = [1, 3, 9, 1, 0, 0x0e, 0xcc, 0x93];
const TUPLE_FLAGS: u8 = 0x1a; // read only, compact, ordered

/// The type of the summary values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SummaryKind {
    Double,
    Integer,
}

/// How summaries of the same key are combined.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Mode {
    Sum,
    Min,
    Max,
    AlwaysOne,
}

impl Mode {
    /// The ordinal of the mode in the Java `DoubleSummary.Mode` and `IntegerSummary.Mode` enums,
    /// which Spark writes after every summary value.
    pub fn ordinal(self) -> u8 {
        match self {
            Self::Sum => 0,
            Self::Min => 1,
            Self::Max => 2,
            Self::AlwaysOne => 3,
        }
    }
}

pub fn parse_mode(function: &str, value: &str) -> Result<Mode> {
    match value.to_ascii_lowercase().as_str() {
        "sum" => Ok(Mode::Sum),
        "min" => Ok(Mode::Min),
        "max" => Ok(Mode::Max),
        "alwaysone" => Ok(Mode::AlwaysOne),
        other => exec_err!(
            "{function} requires the summary mode to be one of sum, min, max or alwaysone, \
             got '{other}'"
        ),
    }
}

pub fn validate_lg(value: i64, function: &str) -> Result<u8> {
    if !(i64::from(MIN_LG_NOM_ENTRIES)..=i64::from(MAX_LG_NOM_ENTRIES)).contains(&value) {
        return exec_err!(
            "{function} requires lgNomEntries between {MIN_LG_NOM_ENTRIES} and \
             {MAX_LG_NOM_ENTRIES}, got {value}"
        );
    }
    Ok(value as u8)
}

/// A summary value together with the ordinal of its mode.
///
/// The serialized form is the one of the Java `DoubleSummary` and `IntegerSummary` that Spark
/// uses: the value in little-endian order, then one byte for the mode.
#[derive(Debug, Clone, Copy)]
pub struct Tagged<T> {
    value: T,
    mode: u8,
}

impl<T: PartialEq> PartialEq for Tagged<T> {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value
    }
}

impl<T: PartialOrd> PartialOrd for Tagged<T> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        self.value.partial_cmp(&other.value)
    }
}

fn short_input(what: &str, error: impl std::fmt::Display) -> Error {
    Error::new(
        ErrorKind::InvalidData,
        format!("insufficient data ({what} summary): {error}"),
    )
}

impl TupleSummaryValue for Tagged<f64> {
    fn serialize_size(&self) -> usize {
        9
    }

    fn serialize_value(&self, bytes: &mut SketchBytes) {
        bytes.write_f64_le(self.value);
        bytes.write_u8(self.mode);
    }

    fn deserialize_value(cursor: &mut SketchSlice<'_>) -> std::result::Result<Self, Error> {
        let value = cursor.read_f64_le().map_err(|e| short_input("double", e))?;
        let mode = cursor.read_u8().map_err(|e| short_input("double", e))?;
        Ok(Self { value, mode })
    }
}

impl TupleSummaryValue for Tagged<i32> {
    fn serialize_size(&self) -> usize {
        5
    }

    fn serialize_value(&self, bytes: &mut SketchBytes) {
        bytes.write_i32_le(self.value);
        bytes.write_u8(self.mode);
    }

    fn deserialize_value(cursor: &mut SketchSlice<'_>) -> std::result::Result<Self, Error> {
        let value = cursor
            .read_i32_le()
            .map_err(|e| short_input("integer", e))?;
        let mode = cursor.read_u8().map_err(|e| short_input("integer", e))?;
        Ok(Self { value, mode })
    }
}

/// The numeric type of a summary.
pub trait Summary:
    std::fmt::Debug + Copy + PartialOrd + Send + Sync + 'static + TupleSummaryValue
{
    const ZERO: Self;
    const ONE: Self;
    /// The identity of `min`.
    const MIN_IDENTITY: Self;
    /// The identity of `max`.
    const MAX_IDENTITY: Self;
    fn plus(self, other: Self) -> Self;
    fn to_f64(self) -> f64;
    /// The same value with the given mode ordinal.
    fn with_mode(self, mode: u8) -> Self;
    /// The values of an array, converted to the summary type. NULLs stay `None`.
    fn extract(array: &ArrayRef) -> Result<Vec<Option<Self>>>;
}

impl Summary for Tagged<f64> {
    const ZERO: Self = Self {
        value: 0.0,
        mode: 0,
    };
    const ONE: Self = Self {
        value: 1.0,
        mode: 0,
    };
    const MIN_IDENTITY: Self = Self {
        value: f64::INFINITY,
        mode: 0,
    };
    const MAX_IDENTITY: Self = Self {
        value: f64::NEG_INFINITY,
        mode: 0,
    };
    fn plus(self, other: Self) -> Self {
        Self {
            value: self.value + other.value,
            mode: self.mode,
        }
    }
    fn to_f64(self) -> f64 {
        self.value
    }
    fn with_mode(self, mode: u8) -> Self {
        Self { mode, ..self }
    }
    fn extract(array: &ArrayRef) -> Result<Vec<Option<Self>>> {
        let array = cast(array, &DataType::Float64)?;
        Ok(array
            .as_primitive::<Float64Type>()
            .iter()
            .map(|v| v.map(|value| Self { value, mode: 0 }))
            .collect())
    }
}

impl Summary for Tagged<i32> {
    const ZERO: Self = Self { value: 0, mode: 0 };
    const ONE: Self = Self { value: 1, mode: 0 };
    const MIN_IDENTITY: Self = Self {
        value: i32::MAX,
        mode: 0,
    };
    const MAX_IDENTITY: Self = Self {
        value: i32::MIN,
        mode: 0,
    };
    fn plus(self, other: Self) -> Self {
        Self {
            value: self.value.wrapping_add(other.value),
            mode: self.mode,
        }
    }
    fn to_f64(self) -> f64 {
        f64::from(self.value)
    }
    fn with_mode(self, mode: u8) -> Self {
        Self { mode, ..self }
    }
    fn extract(array: &ArrayRef) -> Result<Vec<Option<Self>>> {
        let array = cast(array, &DataType::Int32)?;
        Ok(array
            .as_primitive::<Int32Type>()
            .iter()
            .map(|v| v.map(|value| Self { value, mode: 0 }))
            .collect())
    }
}

/// The summary policy of a mode.
#[derive(Debug, Clone, Copy)]
pub struct ModePolicy<S> {
    mode: Mode,
    marker: PhantomData<fn() -> S>,
}

impl<S> ModePolicy<S> {
    pub fn new(mode: Mode) -> Self {
        Self {
            mode,
            marker: PhantomData,
        }
    }
}

impl<S: Summary> SummaryPolicy for ModePolicy<S> {
    type Summary = S;

    fn create(&self) -> S {
        identity::<S>(self.mode)
    }
}

impl<S: Summary> SummaryUpdatePolicy<S> for ModePolicy<S> {
    fn update(&self, summary: &mut S, value: S) {
        self.combine(summary, &value);
    }
}

impl<S: Summary> SummaryCombinePolicy for ModePolicy<S> {
    fn combine(&self, summary: &mut S, other: &S) {
        let tag = self.mode.ordinal();
        match self.mode {
            Mode::Sum => *summary = summary.plus(*other).with_mode(tag),
            Mode::Min => {
                if *other < *summary {
                    *summary = other.with_mode(tag);
                }
            }
            Mode::Max => {
                if *other > *summary {
                    *summary = other.with_mode(tag);
                }
            }
            Mode::AlwaysOne => *summary = S::ONE.with_mode(tag),
        }
    }
}

pub(crate) fn empty_bytes() -> Vec<u8> {
    EMPTY_TUPLE_SKETCH.to_vec()
}

pub(crate) fn deserialize<S: Summary>(
    bytes: &[u8],
    function: &str,
) -> Result<CompactTupleSketch<S>> {
    CompactTupleSketch::<S>::deserialize(bytes).map_err(|error| {
        DataFusionError::Execution(format!(
            "{function} received an invalid tuple sketch: {error}"
        ))
    })
}

fn execution<E: std::fmt::Display>(function: &str, what: &str, error: E) -> DataFusionError {
    DataFusionError::Execution(format!("{function} could not {what}: {error}"))
}

pub(crate) fn new_sketch<S: Summary>(lg: u8, mode: Mode) -> Result<TupleSketch<ModePolicy<S>>> {
    TupleSketchBuilder::new(ModePolicy::<S>::new(mode))
        .lg_k(lg.max(5))
        .build()
        .map_err(|e| execution("tuple sketch", "create a sketch", e))
}

pub(crate) fn sketch_bytes<S: Summary>(sketch: &TupleSketch<ModePolicy<S>>) -> Vec<u8> {
    sketch.compact(true).serialize()
}

/// Adds the rows of `keys` and their `values` to the sketch. A row with a NULL key or value is
/// skipped, as are empty string and binary keys.
pub(crate) fn update_from_arrays<S: Summary>(
    sketch: &mut TupleSketch<ModePolicy<S>>,
    keys: &ArrayRef,
    values: &ArrayRef,
    function: &str,
) -> Result<()> {
    let values = S::extract(values)?;
    macro_rules! each {
        ($iter:expr, |$k:ident| $key:expr) => {
            for (row, $k) in $iter.enumerate() {
                if let (Some($k), Some(Some(v))) = ($k, values.get(row)) {
                    sketch.update($key, *v);
                }
            }
        };
    }
    macro_rules! each_text {
        ($iter:expr) => {
            for (row, k) in $iter.enumerate() {
                if let (Some(k), Some(Some(v))) = (k, values.get(row))
                    && !k.is_empty()
                {
                    sketch.update(raw_bytes::from_str(k), *v);
                }
            }
        };
    }
    match keys.data_type() {
        DataType::Int32 => each!(keys.as_primitive::<Int32Type>().iter(), |k| i64::from(k)),
        DataType::Int64 => each!(keys.as_primitive::<Int64Type>().iter(), |k| k),
        DataType::UInt32 => each!(keys.as_primitive::<UInt32Type>().iter(), |k| u64::from(k)),
        DataType::UInt64 => each!(keys.as_primitive::<UInt64Type>().iter(), |k| k),
        DataType::Float32 => each!(keys.as_primitive::<Float32Type>().iter(), |k| {
            canonical_float::from_f32(k)
        }),
        DataType::Float64 => each!(keys.as_primitive::<Float64Type>().iter(), |k| {
            canonical_float::from_f64(k)
        }),
        DataType::Binary => {
            for (row, k) in keys.as_binary::<i32>().iter().enumerate() {
                if let (Some(k), Some(Some(v))) = (k, values.get(row))
                    && !k.is_empty()
                {
                    sketch.update(raw_bytes::from_slice(k), *v);
                }
            }
        }
        DataType::Utf8 => each_text!(keys.as_string::<i32>().iter()),
        DataType::LargeUtf8 => each_text!(keys.as_string::<i64>().iter()),
        DataType::Utf8View => each_text!(keys.as_string_view().iter()),
        DataType::List(_) | DataType::LargeList(_) => {
            let lists: Vec<Option<ArrayRef>> = match keys.data_type() {
                DataType::List(_) => keys.as_list::<i32>().iter().collect(),
                _ => keys.as_list::<i64>().iter().collect(),
            };
            let mut scratch = Vec::new();
            for (row, cell) in lists.iter().enumerate() {
                let (Some(cell), Some(Some(v))) = (cell, values.get(row)) else {
                    continue;
                };
                if cell.is_empty() {
                    continue;
                }
                // Spark hashes the whole array as one entity.
                scratch.clear();
                match cell.data_type() {
                    DataType::Int32 => {
                        for x in cell.as_primitive::<Int32Type>().iter() {
                            scratch.extend_from_slice(&x.unwrap_or(0).to_le_bytes());
                        }
                    }
                    DataType::Int64 => {
                        for x in cell.as_primitive::<Int64Type>().iter() {
                            scratch.extend_from_slice(&x.unwrap_or(0).to_le_bytes());
                        }
                    }
                    other => {
                        return exec_err!("{function} does not support array element type {other}");
                    }
                }
                sketch.update(raw_bytes::from_slice(scratch.as_slice()), *v);
            }
        }
        DataType::Null => {}
        other => return exec_err!("{function} does not support input type {other}"),
    }
    Ok(())
}

/// The union of serialized sketches.
pub(crate) fn union_bytes<'a, S: Summary, I>(
    sketches: I,
    lg: u8,
    mode: Mode,
    function: &str,
) -> Result<Vec<u8>>
where
    I: IntoIterator<Item = &'a [u8]>,
{
    let mut union = TupleUnionBuilder::new(ModePolicy::<S>::new(mode))
        .lg_k(lg.max(5))
        .build()
        .map_err(|e| execution(function, "create a tuple union", e))?;
    for bytes in sketches {
        let sketch = deserialize::<S>(bytes, function)?;
        union
            .update(&sketch)
            .map_err(|e| execution(function, "union tuple sketches", e))?;
    }
    Ok(union.to_sketch(true).serialize())
}

pub(crate) fn intersect_bytes<S: Summary>(
    left: &[u8],
    right: &[u8],
    mode: Mode,
    function: &str,
) -> Result<Vec<u8>> {
    let left = deserialize::<S>(left, function)?;
    let right = deserialize::<S>(right, function)?;
    let mut intersection = TupleIntersection::new(ModePolicy::<S>::new(mode));
    for sketch in [&left, &right] {
        intersection
            .update(sketch)
            .map_err(|e| execution(function, "intersect tuple sketches", e))?;
    }
    let result = intersection
        .to_sketch(true)
        .ok_or_else(|| execution(function, "intersect tuple sketches", "no result"))?;
    Ok(result.serialize())
}

pub(crate) fn difference_bytes<S: Summary>(
    left: &[u8],
    right: &[u8],
    function: &str,
) -> Result<Vec<u8>> {
    let left = deserialize::<S>(left, function)?;
    let right = deserialize::<S>(right, function)?;
    let result = TupleANotB::default()
        .compute(&left, &right, true)
        .map_err(|e| execution(function, "subtract tuple sketches", e))?;
    Ok(result.serialize())
}

/// The estimated number of distinct keys.
pub(crate) fn estimate<S: Summary>(bytes: &[u8], function: &str) -> Result<f64> {
    Ok(deserialize::<S>(bytes, function)?.estimate())
}

/// The sampling rate (theta) of a sketch, between 0.0 and 1.0.
pub(crate) fn theta<S: Summary>(bytes: &[u8], function: &str) -> Result<f64> {
    Ok(deserialize::<S>(bytes, function)?.theta())
}

/// The summary a theta sketch key gets: the identity of the mode, as in Spark.
pub(crate) fn identity<S: Summary>(mode: Mode) -> S {
    let value = match mode {
        Mode::Min => S::MIN_IDENTITY,
        Mode::Max => S::MAX_IDENTITY,
        Mode::AlwaysOne => S::ONE,
        Mode::Sum => S::ZERO,
    };
    value.with_mode(mode.ordinal())
}

/// The summary of the whole sketch, aggregated over the retained entries. Like Spark, it is
/// not scaled by the sampling rate, and an empty sketch gives zero.
pub(crate) fn summary_value<S: Summary>(bytes: &[u8], mode: Mode, function: &str) -> Result<f64> {
    let sketch = deserialize::<S>(bytes, function)?;
    if sketch.is_empty() || sketch.num_retained() == 0 {
        return Ok(0.0);
    }
    let values = sketch.iter().map(|entry| entry.summary().to_f64());
    Ok(match mode {
        Mode::Min => values.fold(f64::INFINITY, f64::min),
        Mode::Max => values.fold(f64::NEG_INFINITY, f64::max),
        Mode::AlwaysOne => sketch.num_retained() as f64,
        Mode::Sum => values.sum::<f64>(),
    })
}

/// A tuple sketch with the same keys as a theta sketch and a constant summary.
pub(crate) fn from_theta_bytes<S: Summary>(
    theta: &[u8],
    summary: S,
    function: &str,
) -> Result<Vec<u8>> {
    let sketch = CompactThetaSketch::deserialize(theta).map_err(|error| {
        DataFusionError::Execution(format!(
            "{function} received an invalid theta sketch: {error}"
        ))
    })?;
    if sketch.is_empty() {
        return Ok(empty_bytes());
    }
    let mut entries: Vec<u64> = sketch.iter().map(|entry| entry.hash()).collect();
    let theta64 = sketch.theta64();
    entries.retain(|hash| *hash != 0 && *hash < theta64);
    entries.sort_unstable();
    entries.dedup();
    let estimation_mode = theta64 < MAX_THETA;
    let pre_longs: u8 = if estimation_mode {
        3
    } else if entries.len() == 1 {
        1
    } else {
        2
    };
    let mut out = vec![pre_longs, 3, 9, 1, 0, TUPLE_FLAGS];
    out.extend_from_slice(&sketch.seed_hash().to_le_bytes());
    if pre_longs > 1 {
        out.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
    }
    if estimation_mode {
        out.extend_from_slice(&theta64.to_le_bytes());
    }
    for hash in entries {
        out.extend_from_slice(&hash.to_le_bytes());
        let mut summary_bytes = SketchBytes::with_capacity(summary.serialize_size());
        summary.serialize_value(&mut summary_bytes);
        out.extend_from_slice(&summary_bytes.into_bytes());
    }
    // Check that the bytes are a valid tuple sketch.
    deserialize::<S>(&out, function)?;
    Ok(out)
}

/// Runs `$body` with `S` set to the summary type of a [`SummaryKind`].
#[macro_export]
macro_rules! with_summary {
    ($kind:expr, $s:ident => $body:expr) => {
        match $kind {
            $crate::utils::tuple_sketch::SummaryKind::Double => {
                type $s = $crate::utils::tuple_sketch::Tagged<f64>;
                $body
            }
            $crate::utils::tuple_sketch::SummaryKind::Integer => {
                type $s = $crate::utils::tuple_sketch::Tagged<i32>;
                $body
            }
        }
    };
}
