// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use arrow::array::{ArrayRef, BinaryArray};
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::cast::as_binary_array;
use datafusion_common::{Result, exec_datafusion_err, exec_err, internal_err, plan_err};
use datafusion_expr::{ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_expr_common::columnar_value::ColumnarValue;
use datafusion_expr_common::signature::{Signature, Volatility};
use datafusion_functions::utils::make_scalar_function;
use datasketches::codec::{SketchBytes, SketchSlice};
use datasketches::error::{Error, ErrorKind};
use datasketches::tuple::{CompactTupleSketch, TupleANotB, TupleSummaryValue};

use crate::error::invalid_arg_count_exec_err;

const SERIAL_VERSION: u8 = 3;
const FAMILY_BYTE: usize = 2;
const TUPLE_FAMILY_ID: u8 = 9;
const COMPACT_SKETCH_TYPE: u8 = 1;
const FLAG_READ_ONLY: u8 = 1 << 1;
const FLAG_EMPTY: u8 = 1 << 2;
const FLAG_COMPACT: u8 = 1 << 3;

/// The Spark `tuple_difference_double` function, which keeps the entries of the first tuple
/// sketch whose keys are not in the second one.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TupleDifferenceDouble {
    signature: Signature,
}

impl Default for TupleDifferenceDouble {
    fn default() -> Self {
        Self::new()
    }
}

impl TupleDifferenceDouble {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for TupleDifferenceDouble {
    fn name(&self) -> &str {
        "tuple_difference_double"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!(
            "`return_type` should not be called; `return_field_from_args` is used instead"
        )
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let nullable = args.arg_fields.iter().any(|f| f.is_nullable());
        Ok(Arc::new(Field::new(
            self.name(),
            DataType::Binary,
            nullable,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        make_scalar_function(tuple_difference_double_inner, vec![])(&args.args)
    }

    // Spark does not cast strings to binary here, unlike the default DataFusion coercion.
    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 2 {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (2, 2),
                arg_types.len(),
            ));
        }
        for (arg_type, position) in arg_types.iter().zip(["first", "second"]) {
            if !matches!(
                arg_type,
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::Null
            ) {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The {position} parameter of `{}` requires the \"BINARY\" type, but got {arg_type}",
                    self.name()
                );
            }
        }
        Ok(vec![DataType::Binary; 2])
    }
}

fn tuple_difference_double_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    let [left, right] = args else {
        return internal_err!("tuple_difference_double requires 2 arguments");
    };
    let result = as_binary_array(left)?
        .iter()
        .zip(as_binary_array(right)?)
        .map(|(left, right)| match (left, right) {
            (Some(left), Some(right)) => difference(left, right).map(Some),
            _ => Ok(None),
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(BinaryArray::from_iter(result)))
}

/// The Java `DoubleSummary`, which is serialized as the value followed by the ordinal of the
/// aggregation mode (sum, min, max, or always one).
#[derive(Debug, Clone, Copy)]
struct DoubleSummary {
    value: f64,
    mode: u8,
}

impl DoubleSummary {
    const SERIALIZED_SIZE: usize = 9;
    const MAX_MODE: u8 = 3;
}

impl TupleSummaryValue for DoubleSummary {
    fn serialize_size(&self) -> usize {
        Self::SERIALIZED_SIZE
    }

    fn serialize_value(&self, bytes: &mut SketchBytes) {
        bytes.write_f64_le(self.value);
        bytes.write_u8(self.mode);
    }

    fn deserialize_value(cursor: &mut SketchSlice<'_>) -> Result<Self, Error> {
        let invalid = |message: String| Error::new(ErrorKind::InvalidData, message);
        let value = cursor.read_f64_le().map_err(|e| invalid(e.to_string()))?;
        let mode = cursor.read_u8().map_err(|e| invalid(e.to_string()))?;
        if mode > Self::MAX_MODE {
            return Err(invalid(format!("invalid double summary mode: {mode}")));
        }
        Ok(Self { value, mode })
    }
}

fn difference(left: &[u8], right: &[u8]) -> Result<Vec<u8>> {
    let left = deserialize(left)?;
    let right = deserialize(right)?;
    let result = TupleANotB::default()
        .compute(&left, &right, false)
        .map_err(|e| exec_datafusion_err!("tuple_difference_double failed: {e}"))?;
    // When the first sketch is in estimation mode but retains no entries, the Java `AnotB`
    // takes theta from the second sketch instead of the minimum of the two.
    let theta =
        if left.num_retained() == 0 && left.is_estimation_mode() && right.is_estimation_mode() {
            right.theta64()
        } else {
            result.theta64()
        };
    Ok(serialize(&result, theta))
}

fn deserialize(bytes: &[u8]) -> Result<CompactTupleSketch<DoubleSummary>> {
    // These are the other sketch families that Spark SQL functions can produce.
    let other_family = match bytes.get(FAMILY_BYTE) {
        Some(3) => Some("COMPACT"),
        Some(7) => Some("HLL"),
        Some(15) => Some("KLL"),
        _ => None,
    };
    if let Some(family) = other_family {
        return exec_err!(
            "[TUPLE_INVALID_INPUT_SKETCH_BUFFER_FAMILY] Invalid call to `tuple_difference_double`: expected TUPLE sketch family but received {family}. Only valid Tuple sketch buffers (produced by `tuple_sketch_agg_*` functions) are supported as inputs."
        );
    }
    CompactTupleSketch::deserialize(bytes).map_err(|e| {
        exec_datafusion_err!(
            "[TUPLE_INVALID_INPUT_SKETCH_BUFFER] Invalid call to `tuple_difference_double`; only valid Tuple sketch buffers are supported as inputs (such as those produced by the corresponding `tuple_sketch_agg_*` function): {e}"
        )
    })
}

/// Serializes the sketch in the same way as the Java `CompactSketch`. Unlike
/// [`CompactTupleSketch::serialize`], this never sets the ordered flag, and it writes the seed
/// hash for empty sketches.
fn serialize(sketch: &CompactTupleSketch<DoubleSummary>, theta: u64) -> Vec<u8> {
    let count = sketch.num_retained();
    let preamble_longs: u8 = if sketch.is_estimation_mode() {
        3
    } else if sketch.is_empty() || count == 1 {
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
        SketchBytes::with_capacity(usize::from(preamble_longs) * 8 + count * entry_size);
    bytes.write_u8(preamble_longs);
    bytes.write_u8(SERIAL_VERSION);
    bytes.write_u8(TUPLE_FAMILY_ID);
    bytes.write_u8(COMPACT_SKETCH_TYPE);
    bytes.write_u8(0); // unused
    bytes.write_u8(flags);
    bytes.write_u16_le(sketch.seed_hash());
    if preamble_longs > 1 {
        bytes.write_u32_le(count as u32);
        bytes.write_u32_le(0); // unused
    }
    if preamble_longs > 2 {
        bytes.write_u64_le(theta);
    }
    for entry in sketch.iter() {
        bytes.write_u64_le(entry.hash());
        entry.summary().serialize_value(&mut bytes);
    }
    bytes.into_bytes()
}
