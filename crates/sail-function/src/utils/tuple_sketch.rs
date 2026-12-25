// SPDX-License-Identifier: Apache-2.0

use datafusion_common::{Result, exec_datafusion_err, exec_err, plan_err};
use datasketches::codec::{SketchBytes, SketchSlice};
use datasketches::error::{Error, ErrorKind};
use datasketches::tuple::{
    CompactTupleSketch, SummaryCombinePolicy, SummaryPolicy, SummaryUpdatePolicy, TupleSummaryValue,
};

pub(crate) const MAX_THETA: u64 = i64::MAX as u64;
const SERIAL_VERSION: u8 = 3;
const FAMILY_BYTE: usize = 2;
const TUPLE_FAMILY_ID: u8 = 9;
const COMPACT_SKETCH_TYPE: u8 = 1;
const FLAG_READ_ONLY: u8 = 1 << 1;
const FLAG_EMPTY: u8 = 1 << 2;
const FLAG_COMPACT: u8 = 1 << 3;

/// The aggregation mode of the numeric summaries. The discriminants are the ordinals of the
/// Java `DoubleSummary.Mode`, which are part of the serialized sketch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SummaryMode {
    Sum = 0,
    Min = 1,
    Max = 2,
    AlwaysOne = 3,
}

impl SummaryMode {
    pub(crate) fn parse(mode: Option<&str>, function_name: &str) -> Result<Self> {
        let Some(mode) = mode else {
            return plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_NULL] Invalid call to `{function_name}`: the mode must not be null"
            );
        };
        match mode.to_lowercase().as_str() {
            "sum" => Ok(Self::Sum),
            "min" => Ok(Self::Min),
            "max" => Ok(Self::Max),
            "alwaysone" => Ok(Self::AlwaysOne),
            _ => plan_err!(
                "[TUPLE_INVALID_SKETCH_MODE] Invalid call to `{function_name}`: mode '{mode}' is not supported. Valid modes are: sum, min, max, alwaysone"
            ),
        }
    }

    fn from_ordinal(ordinal: u8) -> Option<Self> {
        [Self::Sum, Self::Min, Self::Max, Self::AlwaysOne]
            .into_iter()
            .find(|mode| *mode as u8 == ordinal)
    }
}

/// The Java `DoubleSummary`, which is serialized as the value followed by the mode ordinal.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DoubleSummary {
    value: f64,
    mode: SummaryMode,
}

impl DoubleSummary {
    const SERIALIZED_SIZE: usize = 9;

    fn new(mode: SummaryMode) -> Self {
        let value = match mode {
            SummaryMode::Sum => 0.0,
            SummaryMode::Min => f64::INFINITY,
            SummaryMode::Max => f64::NEG_INFINITY,
            SummaryMode::AlwaysOne => 1.0,
        };
        Self { value, mode }
    }

    pub(crate) fn value(&self) -> f64 {
        self.value
    }

    /// Adds a value in the same way as Java, where the comparisons ignore NaN.
    fn update(&mut self, value: f64) {
        match self.mode {
            SummaryMode::Sum => self.value += value,
            SummaryMode::Min if value < self.value => self.value = value,
            SummaryMode::Max if value > self.value => self.value = value,
            SummaryMode::Min | SummaryMode::Max => {}
            SummaryMode::AlwaysOne => self.value = 1.0,
        }
    }
}

impl TupleSummaryValue for DoubleSummary {
    fn serialize_size(&self) -> usize {
        Self::SERIALIZED_SIZE
    }

    fn serialize_value(&self, bytes: &mut SketchBytes) {
        bytes.write_f64_le(self.value);
        bytes.write_u8(self.mode as u8);
    }

    fn deserialize_value(cursor: &mut SketchSlice<'_>) -> Result<Self, Error> {
        let invalid = |message: String| Error::new(ErrorKind::InvalidData, message);
        let value = cursor.read_f64_le().map_err(|e| invalid(e.to_string()))?;
        let ordinal = cursor.read_u8().map_err(|e| invalid(e.to_string()))?;
        let mode = SummaryMode::from_ordinal(ordinal)
            .ok_or_else(|| invalid(format!("invalid double summary mode: {ordinal}")))?;
        Ok(Self { value, mode })
    }
}

/// Creates, updates and merges double summaries with a single aggregation mode.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DoubleSummaryPolicy(pub(crate) SummaryMode);

impl SummaryPolicy for DoubleSummaryPolicy {
    type Summary = DoubleSummary;

    fn create(&self) -> DoubleSummary {
        DoubleSummary::new(self.0)
    }
}

impl SummaryUpdatePolicy<f64> for DoubleSummaryPolicy {
    fn update(&self, summary: &mut DoubleSummary, value: f64) {
        summary.update(value);
    }
}

impl SummaryCombinePolicy for DoubleSummaryPolicy {
    fn combine(&self, summary: &mut DoubleSummary, other: &DoubleSummary) {
        summary.update(other.value);
    }
}

pub(crate) fn deserialize_double_sketch(
    bytes: &[u8],
    function_name: &str,
) -> Result<CompactTupleSketch<DoubleSummary>> {
    // These are the other sketch families that Spark SQL functions can produce.
    let other_family = match bytes.get(FAMILY_BYTE) {
        Some(3) => Some("COMPACT"),
        Some(7) => Some("HLL"),
        Some(15) => Some("KLL"),
        _ => None,
    };
    if let Some(family) = other_family {
        return exec_err!(
            "[TUPLE_INVALID_INPUT_SKETCH_BUFFER_FAMILY] Invalid call to `{function_name}`: expected TUPLE sketch family but received {family}. Only valid Tuple sketch buffers (produced by `tuple_sketch_agg_*` functions) are supported as inputs."
        );
    }
    CompactTupleSketch::deserialize(bytes).map_err(|e| {
        exec_datafusion_err!(
            "[TUPLE_INVALID_INPUT_SKETCH_BUFFER] Invalid call to `{function_name}`; only valid Tuple sketch buffers are supported as inputs (such as those produced by the corresponding `tuple_sketch_agg_*` function): {e}"
        )
    })
}

/// Returns the theta that leaves at most `2^lg_nom_entries` entries in the sketch.
pub(crate) fn nominal_theta(sketch: &CompactTupleSketch<DoubleSummary>, lg_nom_entries: u8) -> u64 {
    let nominal_entries = 1usize << lg_nom_entries;
    if sketch.num_retained() <= nominal_entries {
        return sketch.theta64();
    }
    let mut hashes: Vec<u64> = sketch.iter().map(|entry| entry.hash()).collect();
    *hashes.select_nth_unstable(nominal_entries).1
}

/// Serializes the entries below `theta` in the same way as the Java `CompactSketch`. Unlike
/// [`CompactTupleSketch::serialize`], this never sets the ordered flag, and it writes the seed
/// hash for empty sketches.
pub(crate) fn serialize_double_sketch(
    sketch: &CompactTupleSketch<DoubleSummary>,
    theta: u64,
) -> Vec<u8> {
    let entries: Vec<_> = sketch.iter().filter(|x| x.hash() < theta).collect();
    let preamble_longs: u8 = if theta < MAX_THETA {
        3
    } else if sketch.is_empty() || entries.len() == 1 {
        1
    } else {
        2
    };
    let mut flags = FLAG_READ_ONLY | FLAG_COMPACT;
    if sketch.is_empty() {
        flags |= FLAG_EMPTY;
    }

    let entry_size = size_of::<u64>() + DoubleSummary::SERIALIZED_SIZE;
    let mut bytes =
        SketchBytes::with_capacity(usize::from(preamble_longs) * 8 + entries.len() * entry_size);
    bytes.write_u8(preamble_longs);
    bytes.write_u8(SERIAL_VERSION);
    bytes.write_u8(TUPLE_FAMILY_ID);
    bytes.write_u8(COMPACT_SKETCH_TYPE);
    bytes.write_u8(0); // unused
    bytes.write_u8(flags);
    bytes.write_u16_le(sketch.seed_hash());
    if preamble_longs > 1 {
        bytes.write_u32_le(entries.len() as u32);
        bytes.write_u32_le(0); // unused
    }
    if preamble_longs > 2 {
        bytes.write_u64_le(theta);
    }
    for entry in entries {
        bytes.write_u64_le(entry.hash());
        entry.summary().serialize_value(&mut bytes);
    }
    bytes.into_bytes()
}
