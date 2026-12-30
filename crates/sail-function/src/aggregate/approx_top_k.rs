// SPDX-License-Identifier: Apache-2.0

//! The `approx_top_k`, `approx_top_k_accumulate` and `approx_top_k_combine` aggregate functions.
//!
//! See [`crate::utils::approx_top_k`] for the sketch and the state format.

use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, Signature, TypeSignature, Volatility,
};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err};

use super::utils::get_scalar_value;
use crate::utils::approx_top_k::{
    DEFAULT_K, DEFAULT_MAX_ITEMS_TRACKED, TopKSketch, build_result_array, build_state_array,
    integer_literal, item_type, item_type_from_result, item_type_from_state, read_binary_array,
    read_state_array, result_data_type, sketch_size_mismatch, state_data_type, validate_k,
    validate_max_items_tracked,
};

fn one_to_three_args() -> Signature {
    Signature::one_of(
        vec![
            TypeSignature::Any(1),
            TypeSignature::Any(2),
            TypeSignature::Any(3),
        ],
        Volatility::Immutable,
    )
}

fn one_or_two_args() -> Signature {
    Signature::one_of(
        vec![TypeSignature::Any(1), TypeSignature::Any(2)],
        Volatility::Immutable,
    )
}

fn check_arity(function: &str, count: usize, min: usize, max: usize) -> Result<()> {
    if count < min || count > max {
        return exec_err!("{function} requires {min} to {max} arguments, got {count}");
    }
    Ok(())
}

fn check_integer_arguments(function: &str, arg_fields: &[FieldRef]) -> Result<()> {
    for field in arg_fields.iter().skip(1) {
        if !matches!(field.data_type(), DataType::Int32 | DataType::Int64) {
            return exec_err!(
                "{function} requires integer literal arguments, got {}",
                field.data_type()
            );
        }
    }
    Ok(())
}

fn literal_argument(
    args: &AccumulatorArgs,
    index: usize,
    function: &str,
    name: &str,
) -> Result<Option<i32>> {
    let Some(expr) = args.exprs.get(index) else {
        return Ok(None);
    };
    let value = get_scalar_value(expr).map_err(|_| {
        datafusion_common::DataFusionError::Plan(format!("{function}: {name} must be a constant"))
    })?;
    integer_literal(&value, function, name).map(Some)
}

// ---------------------------------------------------------------------------------------------
// approx_top_k(expr, k, maxItemsTracked)
// ---------------------------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ApproxTopK {
    signature: Signature,
}

impl Default for ApproxTopK {
    fn default() -> Self {
        Self::new()
    }
}

impl ApproxTopK {
    pub fn new() -> Self {
        Self {
            signature: one_to_three_args(),
        }
    }
}

impl AggregateUDFImpl for ApproxTopK {
    fn name(&self) -> &str {
        "approx_top_k"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!("`return_type` should not be called; `return_field` is used instead")
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        check_arity(self.name(), arg_fields.len(), 1, 3)?;
        check_integer_arguments(self.name(), arg_fields)?;
        let item_type = item_type(arg_fields[0].data_type())?;
        Ok(Arc::new(Field::new(
            self.name(),
            result_data_type(&item_type),
            // NULL for a correlated subquery row without a match, as in Spark.
            true,
        )))
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let name = self.name();
        let k = literal_argument(&args, 1, name, "k")?.unwrap_or(DEFAULT_K);
        let max_items_tracked = literal_argument(&args, 2, name, "maxItemsTracked")?
            .unwrap_or(DEFAULT_MAX_ITEMS_TRACKED);
        validate_k(k)?;
        validate_max_items_tracked(max_items_tracked, Some(k))?;
        let item_type = item_type_from_result(args.return_field.data_type())?;
        Ok(Box::new(TopKAccumulator {
            sketch: TopKSketch::new(&item_type, max_items_tracked)?,
            item_type,
            output: Output::TopK(usize::try_from(k).unwrap_or(usize::MAX)),
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format_state_name(args.name, "approx_top_k"),
            DataType::Binary,
            true,
        ))])
    }
}

// ---------------------------------------------------------------------------------------------
// approx_top_k_accumulate(expr, maxItemsTracked)
// ---------------------------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ApproxTopKAccumulate {
    signature: Signature,
}

impl Default for ApproxTopKAccumulate {
    fn default() -> Self {
        Self::new()
    }
}

impl ApproxTopKAccumulate {
    pub fn new() -> Self {
        Self {
            signature: one_or_two_args(),
        }
    }
}

impl AggregateUDFImpl for ApproxTopKAccumulate {
    fn name(&self) -> &str {
        "approx_top_k_accumulate"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!("`return_type` should not be called; `return_field` is used instead")
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        check_arity(self.name(), arg_fields.len(), 1, 2)?;
        check_integer_arguments(self.name(), arg_fields)?;
        let item_type = item_type(arg_fields[0].data_type())?;
        Ok(Arc::new(Field::new(
            self.name(),
            state_data_type(&item_type),
            // NULL for a correlated subquery row without a match, as in Spark.
            true,
        )))
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let name = self.name();
        let max_items_tracked = literal_argument(&args, 1, name, "maxItemsTracked")?
            .unwrap_or(DEFAULT_MAX_ITEMS_TRACKED);
        validate_max_items_tracked(max_items_tracked, None)?;
        let item_type = item_type_from_state(args.return_field.data_type())?;
        Ok(Box::new(TopKAccumulator {
            sketch: TopKSketch::new(&item_type, max_items_tracked)?,
            item_type,
            output: Output::State,
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format_state_name(args.name, "approx_top_k"),
            DataType::Binary,
            true,
        ))])
    }
}

#[derive(Debug)]
enum Output {
    /// The `k` most frequent items, for `approx_top_k`.
    TopK(usize),
    /// The sketch state, for `approx_top_k_accumulate`.
    State,
}

#[derive(Debug)]
struct TopKAccumulator {
    sketch: TopKSketch,
    item_type: DataType,
    output: Output,
}

impl Accumulator for TopKAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.sketch.update_array(&values[0])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let array = match &self.output {
            Output::TopK(k) => build_result_array(
                &self.item_type,
                &[Some(self.sketch.top_k(*k, &self.item_type))],
            )?,
            Output::State => build_state_array(&self.item_type, &[Some(&self.sketch)])?,
        };
        ScalarValue::try_from_array(&array, 0)
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.sketch.size()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(Some(self.sketch.to_bytes()))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for other in read_binary_array(&states[0])? {
            if let Some(other) = other? {
                self.sketch.merge(&other)?;
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------
// approx_top_k_combine(state, maxItemsTracked)
// ---------------------------------------------------------------------------------------------

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct ApproxTopKCombine {
    signature: Signature,
}

impl Default for ApproxTopKCombine {
    fn default() -> Self {
        Self::new()
    }
}

impl ApproxTopKCombine {
    pub fn new() -> Self {
        Self {
            signature: one_or_two_args(),
        }
    }
}

impl AggregateUDFImpl for ApproxTopKCombine {
    fn name(&self) -> &str {
        "approx_top_k_combine"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!("`return_type` should not be called; `return_field` is used instead")
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        check_arity(self.name(), arg_fields.len(), 1, 2)?;
        check_integer_arguments(self.name(), arg_fields)?;
        let item_type = item_type_from_state(arg_fields[0].data_type())?;
        Ok(Arc::new(Field::new(
            self.name(),
            state_data_type(&item_type),
            true,
        )))
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let name = self.name();
        let max_items_tracked = literal_argument(&args, 1, name, "maxItemsTracked")?;
        if let Some(max_items_tracked) = max_items_tracked {
            validate_max_items_tracked(max_items_tracked, None)?;
        }
        let item_type = item_type_from_state(args.return_field.data_type())?;
        Ok(Box::new(CombineAccumulator {
            sketch: None,
            item_type,
            max_items_tracked,
        }))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format_state_name(args.name, "approx_top_k"),
            DataType::Binary,
            true,
        ))])
    }
}

#[derive(Debug)]
struct CombineAccumulator {
    sketch: Option<TopKSketch>,
    item_type: DataType,
    /// The explicit `maxItemsTracked` of the combined sketch. If absent, all input sketches
    /// must have the same `maxItemsTracked`.
    max_items_tracked: Option<i32>,
}

impl CombineAccumulator {
    fn absorb(&mut self, other: &TopKSketch) -> Result<()> {
        other.check_item_type(&self.item_type)?;
        match &mut self.sketch {
            Some(sketch) => {
                // Without an explicit `maxItemsTracked`, every sketch must have the same size,
                // including the sketches that have no items, as in Spark.
                if self.max_items_tracked.is_none()
                    && sketch.max_items_tracked() != other.max_items_tracked()
                {
                    return Err(sketch_size_mismatch(
                        sketch.max_items_tracked(),
                        other.max_items_tracked(),
                    ));
                }
                sketch.merge(other)
            }
            None => {
                // With an explicit `maxItemsTracked`, the result is limited to it. Without
                // it, the result has the size of the input sketches, but the merge must not
                // discard items that they tracked exactly, as in Spark.
                let mut sketch = match self.max_items_tracked {
                    Some(max_items_tracked) => TopKSketch::new(&self.item_type, max_items_tracked)?,
                    None => TopKSketch::for_merge(&self.item_type, other.max_items_tracked())?,
                };
                sketch.merge(other)?;
                self.sketch = Some(sketch);
                Ok(())
            }
        }
    }
}

impl Accumulator for CombineAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for other in read_state_array(&values[0])? {
            if let Some(other) = other? {
                self.absorb(&other)?;
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        // An aggregate without any input sketch is an empty sketch of the explicit size, or of
        // the default size if it is omitted, as in Spark. It is created only here, so the
        // partial states of empty groups stay neutral in the size checks.
        let empty;
        let sketch = match &self.sketch {
            Some(sketch) => sketch,
            None => {
                empty = TopKSketch::new(
                    &self.item_type,
                    self.max_items_tracked.unwrap_or(DEFAULT_MAX_ITEMS_TRACKED),
                )?;
                &empty
            }
        };
        let array = build_state_array(&self.item_type, &[Some(sketch)])?;
        ScalarValue::try_from_array(&array, 0)
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.sketch.as_ref().map(TopKSketch::size).unwrap_or(0)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(
            self.sketch.as_ref().map(TopKSketch::to_bytes),
        )])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for other in read_binary_array(&states[0])? {
            if let Some(other) = other? {
                self.absorb(&other)?;
            }
        }
        Ok(())
    }
}
