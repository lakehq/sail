// SPDX-License-Identifier: Apache-2.0

//! The `kll_sketch_agg_*` and `kll_merge_agg_*` aggregate functions.
//!
//! See [`crate::utils::kll_sketch`] for the sketch.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray};
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, Signature, TypeSignature, Volatility,
};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};

use super::utils::get_scalar_value;
use crate::utils::kll_sketch::{DEFAULT_K, KllAny, KllKind, validate_k};

fn one_or_two_args() -> Signature {
    Signature::one_of(
        vec![TypeSignature::Any(1), TypeSignature::Any(2)],
        Volatility::Immutable,
    )
}

fn check_k_field(function: &str, arg_fields: &[FieldRef]) -> Result<()> {
    if arg_fields.is_empty() || arg_fields.len() > 2 {
        return exec_err!(
            "{function} requires 1 or 2 arguments, got {}",
            arg_fields.len()
        );
    }
    if let Some(k) = arg_fields.get(1)
        && !matches!(
            k.data_type(),
            DataType::Int8 | DataType::Int16 | DataType::Int32
        )
    {
        return exec_err!(
            "{function} requires an integer k argument, got {}",
            k.data_type()
        );
    }
    Ok(())
}

/// Reads the constant `k` argument, or the default value if it is absent.
fn k_argument(args: &AccumulatorArgs, function: &str) -> Result<u16> {
    let Some(expr) = args.exprs.get(1) else {
        return validate_k(DEFAULT_K, function);
    };
    let value = get_scalar_value(expr).map_err(|_| {
        datafusion_common::DataFusionError::Plan(format!(
            "[KLL_SKETCH_K_MUST_BE_CONSTANT] For function {function}, the k parameter must be a \
             constant value, but got a non-constant expression."
        ))
    })?;
    let k = match value {
        ScalarValue::Int8(Some(v)) => i32::from(v),
        ScalarValue::Int16(Some(v)) => i32::from(v),
        ScalarValue::Int32(Some(v)) => v,
        ScalarValue::Int64(Some(v)) => i32::try_from(v).unwrap_or(i32::MAX),
        value if value.is_null() => return exec_err!("{function}: k must not be NULL"),
        value => {
            return exec_err!(
                "{function} requires an integer k argument, got {}",
                value.data_type()
            );
        }
    };
    validate_k(k, function)
}

fn state_fields(args: StateFieldsArgs) -> Vec<FieldRef> {
    vec![Arc::new(Field::new(
        format_state_name(args.name, "kll_sketch"),
        DataType::Binary,
        true,
    ))]
}

fn empty_sketch_bytes(kind: KllKind, function: &str) -> Result<ScalarValue> {
    let k = validate_k(DEFAULT_K, function)?;
    Ok(ScalarValue::Binary(Some(KllAny::new(kind, k)?.to_bytes())))
}

// ---------------------------------------------------------------------------------------------
// kll_sketch_agg_<type>(expr[, k])
// ---------------------------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct KllSketchAgg {
    name: String,
    kind: KllKind,
    signature: Signature,
}

impl KllSketchAgg {
    /// Creates the function for a name such as `kll_sketch_agg_bigint`.
    pub fn from_name(name: &str) -> Option<Self> {
        match KllKind::split_name(name)? {
            ("kll_sketch_agg", kind) => Some(Self::new(kind)),
            _ => None,
        }
    }

    pub fn new(kind: KllKind) -> Self {
        Self {
            name: format!("kll_sketch_agg_{}", kind.suffix()),
            kind,
            signature: one_or_two_args(),
        }
    }
}

impl AggregateUDFImpl for KllSketchAgg {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!("`return_type` should not be called; `return_field` is used instead")
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        check_k_field(self.name(), arg_fields)?;
        let input = arg_fields[0].data_type();
        if !self.kind.accepts(input) && !input.is_null() {
            return exec_err!("{} does not support input type {input}", self.name());
        }
        Ok(Arc::new(Field::new(self.name(), DataType::Binary, false)))
    }

    fn default_value(&self, _data_type: &DataType) -> Result<ScalarValue> {
        empty_sketch_bytes(self.kind, self.name())
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let k = k_argument(&args, self.name())?;
        Ok(Box::new(KllAccumulator {
            name: self.name.clone(),
            kind: self.kind,
            sketch: KllAny::new(self.kind, k)?,
            ingest: Ingest::Values,
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(state_fields(args))
    }
}

// ---------------------------------------------------------------------------------------------
// kll_merge_agg_<type>(sketch[, k])
// ---------------------------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct KllMergeAgg {
    name: String,
    kind: KllKind,
    signature: Signature,
}

impl KllMergeAgg {
    /// Creates the function for a name such as `kll_merge_agg_bigint`.
    pub fn from_name(name: &str) -> Option<Self> {
        match KllKind::split_name(name)? {
            ("kll_merge_agg", kind) => Some(Self::new(kind)),
            _ => None,
        }
    }

    pub fn new(kind: KllKind) -> Self {
        Self {
            name: format!("kll_merge_agg_{}", kind.suffix()),
            kind,
            signature: one_or_two_args(),
        }
    }
}

impl AggregateUDFImpl for KllMergeAgg {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!("`return_type` should not be called; `return_field` is used instead")
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        check_k_field(self.name(), arg_fields)?;
        let input = arg_fields[0].data_type();
        if !matches!(input, DataType::Binary | DataType::Null) {
            return exec_err!("{} requires a binary sketch, got {input}", self.name());
        }
        Ok(Arc::new(Field::new(self.name(), DataType::Binary, false)))
    }

    fn default_value(&self, _data_type: &DataType) -> Result<ScalarValue> {
        empty_sketch_bytes(self.kind, self.name())
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let k = k_argument(&args, self.name())?;
        Ok(Box::new(KllAccumulator {
            name: self.name.clone(),
            kind: self.kind,
            sketch: KllAny::new(self.kind, k)?,
            ingest: Ingest::Sketches,
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(state_fields(args))
    }
}

#[derive(Debug)]
enum Ingest {
    /// The input rows are values to add to the sketch.
    Values,
    /// The input rows are serialized sketches to merge.
    Sketches,
}

#[derive(Debug)]
struct KllAccumulator {
    name: String,
    kind: KllKind,
    sketch: KllAny,
    ingest: Ingest,
}

impl KllAccumulator {
    fn merge_binary(&mut self, array: &ArrayRef) -> Result<()> {
        if array.data_type().is_null() {
            return Ok(());
        }
        let Some(array) = array.as_binary_opt::<i32>() else {
            return exec_err!(
                "{}: expected a binary sketch, got {}",
                self.name,
                array.data_type()
            );
        };
        for bytes in array.iter().flatten() {
            // The state of an empty accumulator is an empty sketch, not an empty byte string.
            let other = KllAny::from_bytes(self.kind, bytes, &self.name)?;
            self.sketch.merge(&other, &self.name)?;
        }
        Ok(())
    }
}

impl Accumulator for KllAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        match self.ingest {
            Ingest::Values => {
                if values[0].data_type().is_null() {
                    return Ok(());
                }
                self.sketch.update_array(&values[0])
            }
            Ingest::Sketches => self.merge_binary(&values[0]),
        }
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Binary(Some(self.sketch.to_bytes())))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.sketch.size()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(Some(self.sketch.to_bytes()))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.merge_binary(&states[0])
    }
}
