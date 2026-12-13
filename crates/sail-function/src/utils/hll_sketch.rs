// SPDX-License-Identifier: Apache-2.0

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{DataType, Int32Type, Int64Type};
use datafusion_common::{DataFusionError, Result, exec_datafusion_err, exec_err};
use datasketches::hash::value::{raw_bytes, sign_extend};
use datasketches::hll::{HllSketch, HllType, HllUnion};

pub(crate) const MIN_LG_CONFIG_K: i32 = 4;
pub(crate) const MAX_LG_CONFIG_K: i32 = 21;
pub const DEFAULT_LG_CONFIG_K: i32 = 12;

pub(crate) fn validate_lg_config_k(value: i32, function_name: &str) -> Result<u8> {
    if !(MIN_LG_CONFIG_K..=MAX_LG_CONFIG_K).contains(&value) {
        exec_err!(
            "{function_name} requires lgConfigK between {MIN_LG_CONFIG_K} and {MAX_LG_CONFIG_K}, got {value}"
        )
    } else {
        Ok(value as u8)
    }
}

pub(crate) fn new_hll_sketch(lg_config_k: u8) -> Result<HllSketch> {
    HllSketch::new(lg_config_k, HllType::Hll8)
        .map_err(|error| exec_datafusion_err!("could not create HLL sketch: {error}"))
}

pub(crate) fn empty_hll_sketch_bytes() -> Result<Vec<u8>> {
    Ok(new_hll_sketch(DEFAULT_LG_CONFIG_K as u8)?.serialize())
}

pub(crate) fn empty_hll_union_bytes() -> Result<Vec<u8>> {
    empty_hll_sketch_bytes()
}

pub(crate) fn estimate_hll_sketch(bytes: &[u8], function_name: &str) -> Result<i64> {
    let sketch = deserialize_hll_sketch(bytes, function_name)?;
    Ok(sketch.estimate().round() as i64)
}

pub(crate) fn normalize_hll_sketch_bytes(bytes: &[u8], function_name: &str) -> Result<Vec<u8>> {
    Ok(deserialize_hll_sketch(bytes, function_name)?.serialize())
}

pub(crate) fn update_hll_sketch_from_array(
    sketch: &mut HllSketch,
    values: &ArrayRef,
) -> Result<()> {
    // Downcast once outside the row loop (the data type and concrete array are
    // loop-invariant); `iter().flatten()` skips nulls without a per-row branch.
    match values.data_type() {
        DataType::Int32 => {
            for v in values.as_primitive::<Int32Type>().iter().flatten() {
                sketch.update(sign_extend::from_i32(v));
            }
        }
        DataType::Int64 => {
            for v in values.as_primitive::<Int64Type>().iter().flatten() {
                sketch.update(v);
            }
        }
        DataType::Binary => {
            for v in values.as_binary::<i32>().iter().flatten() {
                if !v.is_empty() {
                    sketch.update(raw_bytes::from_slice(v));
                }
            }
        }
        DataType::BinaryView => {
            for v in values.as_binary_view().iter().flatten() {
                if !v.is_empty() {
                    sketch.update(raw_bytes::from_slice(v));
                }
            }
        }
        DataType::Utf8 => {
            for v in values.as_string::<i32>().iter().flatten() {
                if !v.is_empty() {
                    sketch.update(raw_bytes::from_str(v));
                }
            }
        }
        DataType::LargeUtf8 => {
            for v in values.as_string::<i64>().iter().flatten() {
                if !v.is_empty() {
                    sketch.update(raw_bytes::from_str(v));
                }
            }
        }
        DataType::Utf8View => {
            for v in values.as_string_view().iter().flatten() {
                if !v.is_empty() {
                    sketch.update(raw_bytes::from_str(v));
                }
            }
        }
        DataType::Null => {}
        data_type => {
            return exec_err!("hll_sketch_agg does not support input type {data_type}");
        }
    }
    Ok(())
}

pub(crate) fn union_hll_sketch_bytes(
    left: &[u8],
    right: &[u8],
    allow_different_lg_config_k: bool,
    function_name: &str,
) -> Result<Vec<u8>> {
    let left = deserialize_hll_sketch(left, function_name)?;
    let right = deserialize_hll_sketch(right, function_name)?;
    if !allow_different_lg_config_k && left.lg_config_k() != right.lg_config_k() {
        return exec_err!(
            "{function_name} cannot union HLL sketches with different lgConfigK values: {} and {}",
            left.lg_config_k(),
            right.lg_config_k()
        );
    }
    let mut union =
        HllUnion::new(left.lg_config_k().min(right.lg_config_k())).map_err(|error| {
            exec_datafusion_err!("{function_name} could not create HLL union: {error}")
        })?;
    union.update(&left);
    union.update(&right);
    Ok(union.to_sketch(HllType::Hll8).serialize())
}

pub(crate) fn union_hll_sketches<'a, I>(
    sketches: I,
    allow_different_lg_config_k: bool,
    function_name: &str,
) -> Result<Vec<u8>>
where
    I: IntoIterator<Item = &'a [u8]>,
{
    let mut union: Option<(u8, HllUnion)> = None;
    for bytes in sketches {
        let sketch = deserialize_hll_sketch(bytes, function_name)?;
        match &mut union {
            Some((expected_lg_config_k, union)) => {
                if !allow_different_lg_config_k && *expected_lg_config_k != sketch.lg_config_k() {
                    return exec_err!(
                        "{function_name} cannot union HLL sketches with different lgConfigK values: {} and {}",
                        *expected_lg_config_k,
                        sketch.lg_config_k()
                    );
                }
                union.update(&sketch);
                *expected_lg_config_k = union.lg_config_k();
            }
            None => {
                let mut next_union = HllUnion::new(sketch.lg_config_k()).map_err(|error| {
                    exec_datafusion_err!("{function_name} could not create HLL union: {error}")
                })?;
                next_union.update(&sketch);
                union = Some((next_union.lg_config_k(), next_union));
            }
        }
    }

    match union {
        Some((_, union)) => Ok(union.to_sketch(HllType::Hll8).serialize()),
        None => empty_hll_sketch_bytes(),
    }
}

fn deserialize_hll_sketch(bytes: &[u8], function_name: &str) -> Result<HllSketch> {
    HllSketch::deserialize(bytes).map_err(|error| {
        DataFusionError::Execution(format!(
            "{function_name} received an invalid HLL sketch: {error}"
        ))
    })
}
