// SPDX-License-Identifier: Apache-2.0

use std::fmt::Debug;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BinaryArray};
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    Accumulator, AggregateUDFImpl, Expr, Signature, TypeSignature, Volatility,
};
use datafusion_common::{DataFusionError, Result, ScalarValue, exec_err, internal_err, plan_err};

use super::utils::get_scalar_value;
use crate::error::{invalid_arg_count_exec_err, unsupported_data_type_exec_err};
use crate::utils::count_min_sketch::CountMinSketchState;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CountMinSketchConfig {
    eps_bits: u64,
    confidence_bits: u64,
    seed: i32,
}

impl CountMinSketchConfig {
    pub fn new(eps: f64, confidence: f64, seed: i32) -> Self {
        Self {
            eps_bits: eps.to_bits(),
            confidence_bits: confidence.to_bits(),
            seed,
        }
    }

    pub fn eps(&self) -> f64 {
        f64::from_bits(self.eps_bits)
    }

    pub fn confidence(&self) -> f64 {
        f64::from_bits(self.confidence_bits)
    }

    pub fn seed(&self) -> i32 {
        self.seed
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct CountMinSketch {
    signature: Signature,
    config: Option<CountMinSketchConfig>,
}

impl Default for CountMinSketch {
    fn default() -> Self {
        Self::new()
    }
}

impl CountMinSketch {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(vec![TypeSignature::Any(4)], Volatility::Immutable),
            config: None,
        }
    }

    pub fn with_config(eps: f64, confidence: f64, seed: i32) -> Self {
        Self {
            config: Some(CountMinSketchConfig::new(eps, confidence, seed)),
            ..Self::new()
        }
    }

    pub fn config(&self) -> Option<CountMinSketchConfig> {
        self.config
    }

    pub fn validate_config(eps: f64, confidence: f64) -> Result<()> {
        CountMinSketchState::validate_dimensions(eps, confidence).map(|_| ())
    }

    pub fn try_bind_args(&self, args: &[Expr]) -> Option<Self> {
        if self.config.is_some() {
            return None;
        }
        let [_value, eps_expr, conf_expr, seed_expr] = args else {
            return None;
        };
        let Expr::Literal(ScalarValue::Float64(Some(eps)), _) = eps_expr else {
            return None;
        };
        let Expr::Literal(ScalarValue::Float64(Some(confidence)), _) = conf_expr else {
            return None;
        };
        let seed = match seed_expr {
            Expr::Literal(ScalarValue::Int32(Some(seed)), _) => *seed,
            Expr::Literal(ScalarValue::Int64(Some(seed)), _) => *seed as i32,
            _ => return None,
        };
        Self::validate_config(*eps, *confidence).ok()?;
        Some(Self::with_config(*eps, *confidence, seed))
    }
}

impl AggregateUDFImpl for CountMinSketch {
    fn name(&self) -> &str {
        "count_min_sketch"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!("`return_type` should not be called; `return_field` is used instead")
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        validate_count_min_sketch_types(arg_fields)?;
        Ok(Arc::new(Field::new(self.name(), DataType::Binary, false)))
    }

    fn default_value(&self, _data_type: &DataType) -> Result<ScalarValue> {
        let Some(config) = self.config else {
            return plan_err!(
                "count_min_sketch requires valid constant eps, confidence, and seed arguments"
            );
        };
        Ok(ScalarValue::Binary(Some(
            CountMinSketchState::new(config.eps(), config.confidence(), config.seed())?.serialize(),
        )))
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let eps = resolve_float64_literal(&acc_args, 1, "eps")?;
        let confidence = resolve_float64_literal(&acc_args, 2, "confidence")?;
        let seed = resolve_seed_literal(&acc_args, 3)?;
        Ok(Box::new(CountMinSketchAccumulator::new(
            eps, confidence, seed,
        )?))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Field::new(
                format_state_name(args.name, "count_min_sketch"),
                DataType::Binary,
                true,
            )
            .into(),
        ])
    }
}

#[derive(Debug)]
struct CountMinSketchAccumulator {
    sketch: CountMinSketchState,
}

impl CountMinSketchAccumulator {
    fn new(eps: f64, confidence: f64, seed: i32) -> Result<Self> {
        Ok(Self {
            sketch: CountMinSketchState::new(eps, confidence, seed)?,
        })
    }
}

impl Accumulator for CountMinSketchAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.sketch.update_from_array(&values[0])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Binary(Some(self.sketch.serialize())))
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.sketch.size()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(Some(self.sketch.serialize()))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(states) = as_binary_array(&states[0], "count_min_sketch state")? else {
            return Ok(());
        };
        for row in 0..states.len() {
            if !states.is_null(row) {
                let other = CountMinSketchState::deserialize(states.value(row))?;
                self.sketch.merge(&other)?;
            }
        }
        Ok(())
    }
}

fn validate_count_min_sketch_types(arg_fields: &[FieldRef]) -> Result<()> {
    let [input, eps, confidence, seed] = arg_fields else {
        return Err(invalid_arg_count_exec_err(
            "count_min_sketch",
            (4, 4),
            arg_fields.len(),
        ));
    };
    match input.data_type() {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Binary
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Null => {}
        data_type => {
            return Err(unsupported_data_type_exec_err(
                "count_min_sketch",
                "TINYINT, SMALLINT, INT, BIGINT, STRING or BINARY",
                data_type,
            ));
        }
    }
    if !matches!(eps.data_type(), DataType::Float64) {
        return exec_err!(
            "count_min_sketch requires a double eps argument, got {}",
            eps.data_type()
        );
    }
    if !matches!(confidence.data_type(), DataType::Float64) {
        return exec_err!(
            "count_min_sketch requires a double confidence argument, got {}",
            confidence.data_type()
        );
    }
    if !matches!(seed.data_type(), DataType::Int32 | DataType::Int64) {
        return exec_err!(
            "count_min_sketch requires an integer seed argument, got {}",
            seed.data_type()
        );
    }
    Ok(())
}

fn resolve_float64_literal(args: &AccumulatorArgs, index: usize, name: &str) -> Result<f64> {
    let value = args.exprs.get(index).ok_or_else(|| {
        DataFusionError::Plan(format!("count_min_sketch requires a {name} argument"))
    })?;
    let value = get_scalar_value(value).map_err(|_| {
        DataFusionError::Plan(format!(
            "count_min_sketch requires {name} to be a constant double value"
        ))
    })?;
    // `validate_count_min_sketch_types` already rejects anything but Float64 for
    // eps/confidence, so only the Float64 literal can reach here.
    match value {
        ScalarValue::Float64(Some(value)) => Ok(value),
        value => Err(DataFusionError::Plan(format!(
            "count_min_sketch requires {name} to be a non-null double literal, got {}",
            value.data_type()
        ))),
    }
}

fn resolve_seed_literal(args: &AccumulatorArgs, index: usize) -> Result<i32> {
    let value = args.exprs.get(index).ok_or_else(|| {
        DataFusionError::Plan("count_min_sketch requires a seed argument".to_string())
    })?;
    let value = get_scalar_value(value).map_err(|_| {
        DataFusionError::Plan("count_min_sketch requires seed to be a constant integer".to_string())
    })?;
    match value {
        ScalarValue::Int32(Some(value)) => Ok(value),
        ScalarValue::Int64(Some(value)) => Ok(value as i32),
        value => Err(DataFusionError::Plan(format!(
            "count_min_sketch requires seed to be a non-null integer literal, got {}",
            value.data_type()
        ))),
    }
}

fn as_binary_array<'a>(array: &'a ArrayRef, context: &str) -> Result<Option<&'a BinaryArray>> {
    if matches!(array.data_type(), DataType::Null) {
        return Ok(None);
    }
    array
        .as_any()
        .downcast_ref::<BinaryArray>()
        .map(Some)
        .ok_or_else(|| {
            DataFusionError::Internal(format!(
                "{context} expected BinaryArray, got {}",
                array.data_type()
            ))
        })
}
