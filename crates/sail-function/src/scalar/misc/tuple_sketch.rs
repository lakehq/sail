// SPDX-License-Identifier: Apache-2.0

use std::cmp::Ordering;
use std::sync::Arc;

use arrow::array::{ArrayRef, BinaryArray, Float64Array};
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::cast::as_binary_array;
use datafusion_common::{Result, ScalarValue, exec_datafusion_err, internal_err, plan_err};
use datafusion_expr::{ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl};
use datafusion_expr_common::columnar_value::ColumnarValue;
use datafusion_expr_common::signature::{Signature, Volatility};
use datafusion_functions::utils::make_scalar_function;
use datasketches::tuple::{CompactTupleSketch, TupleANotB};

use crate::error::invalid_arg_count_exec_err;
use crate::utils::tuple_sketch::{
    DoubleSummary, SummaryMode, deserialize_double_sketch, serialize_double_sketch,
};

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

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 2 {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (2, 2),
                arg_types.len(),
            ));
        }
        check_binary_type(&arg_types[0], self.name(), "first")?;
        check_binary_type(&arg_types[1], self.name(), "second")?;
        Ok(vec![DataType::Binary; 2])
    }
}

/// Spark does not cast strings to binary here, unlike the default DataFusion coercion.
fn check_binary_type(arg_type: &DataType, function_name: &str, position: &str) -> Result<()> {
    if matches!(
        arg_type,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView | DataType::Null
    ) {
        Ok(())
    } else {
        plan_err!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The {position} parameter of `{function_name}` requires the \"BINARY\" type, but got {arg_type}"
        )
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

fn difference(left: &[u8], right: &[u8]) -> Result<Vec<u8>> {
    let left = deserialize_double_sketch(left, "tuple_difference_double")?;
    let right = deserialize_double_sketch(right, "tuple_difference_double")?;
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
    Ok(serialize_double_sketch(&result, theta))
}

fn double_field(
    function_name: &str,
    max_arg_count: i32,
    args: &ReturnFieldArgs,
) -> Result<FieldRef> {
    let Some(sketch) = args.arg_fields.first() else {
        return Err(invalid_arg_count_exec_err(
            function_name,
            (1, max_arg_count),
            0,
        ));
    };
    Ok(Arc::new(Field::new(
        function_name,
        DataType::Float64,
        sketch.is_nullable(),
    )))
}

/// Computes a double value from each sketch, where null sketches give null values.
fn map_sketches(
    sketches: &ColumnarValue,
    function_name: &str,
    f: impl Fn(&CompactTupleSketch<DoubleSummary>) -> f64 + Send + Sync + 'static,
) -> Result<ColumnarValue> {
    let function_name = function_name.to_string();
    let inner = move |args: &[ArrayRef]| -> Result<ArrayRef> {
        let values = as_binary_array(&args[0])?
            .iter()
            .map(|bytes| {
                bytes
                    .map(|bytes| deserialize_double_sketch(bytes, &function_name).map(|x| f(&x)))
                    .transpose()
            })
            .collect::<Result<Float64Array>>()?;
        Ok(Arc::new(values))
    };
    make_scalar_function(inner, vec![])(std::slice::from_ref(sketches))
}

/// The Spark `tuple_sketch_estimate_double` function, which returns the estimated number of unique keys.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TupleSketchEstimateDouble {
    signature: Signature,
}

impl Default for TupleSketchEstimateDouble {
    fn default() -> Self {
        Self::new()
    }
}

impl TupleSketchEstimateDouble {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for TupleSketchEstimateDouble {
    fn name(&self) -> &str {
        "tuple_sketch_estimate_double"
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
        double_field(self.name(), 1, &args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        map_sketches(&args.args[0], self.name(), |sketch| sketch.estimate())
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [arg_type] = arg_types else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                arg_types.len(),
            ));
        };
        check_binary_type(arg_type, self.name(), "first")?;
        Ok(vec![DataType::Binary])
    }
}

/// The Spark `tuple_sketch_theta_double` function, which returns the sampling rate of the sketch.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TupleSketchThetaDouble {
    signature: Signature,
}

impl Default for TupleSketchThetaDouble {
    fn default() -> Self {
        Self::new()
    }
}

impl TupleSketchThetaDouble {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for TupleSketchThetaDouble {
    fn name(&self) -> &str {
        "tuple_sketch_theta_double"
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
        double_field(self.name(), 1, &args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        map_sketches(&args.args[0], self.name(), |sketch| sketch.theta())
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [arg_type] = arg_types else {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 1),
                arg_types.len(),
            ));
        };
        check_binary_type(arg_type, self.name(), "first")?;
        Ok(vec![DataType::Binary])
    }
}

/// The Spark `tuple_sketch_summary_double` function, which returns the aggregated summaries of the retained keys.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct TupleSketchSummaryDouble {
    signature: Signature,
}

impl Default for TupleSketchSummaryDouble {
    fn default() -> Self {
        Self::new()
    }
}

impl TupleSketchSummaryDouble {
    const NAME: &'static str = "tuple_sketch_summary_double";

    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }

    /// Parses the constant `mode` argument, which must be a string or NULL.
    pub fn parse_mode(mode: &ScalarValue) -> Result<SummaryMode> {
        Self::check_mode_type(&mode.data_type())?;
        let mode = mode.cast_to(&DataType::Utf8)?;
        SummaryMode::parse(mode.try_as_str().flatten(), Self::NAME)
    }

    fn check_mode_type(mode: &DataType) -> Result<()> {
        if mode.is_string() || mode.is_null() {
            Ok(())
        } else {
            plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The second parameter of `{}` requires the \"STRING\" type, but got {mode}",
                Self::NAME
            )
        }
    }
}

impl ScalarUDFImpl for TupleSketchSummaryDouble {
    fn name(&self) -> &str {
        Self::NAME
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
        double_field(self.name(), 2, &args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let mode = match args.args.get(1) {
            None => SummaryMode::Sum,
            Some(ColumnarValue::Scalar(mode)) => Self::parse_mode(mode)?,
            Some(_) => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] The mode of `{}` must be a constant",
                    self.name()
                );
            }
        };
        map_sketches(&args.args[0], self.name(), move |sketch| {
            aggregate_summaries(sketch, mode)
        })
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if !(1..=2).contains(&arg_types.len()) {
            return Err(invalid_arg_count_exec_err(
                self.name(),
                (1, 2),
                arg_types.len(),
            ));
        }
        check_binary_type(&arg_types[0], self.name(), "first")?;
        match arg_types.get(1) {
            None => Ok(vec![DataType::Binary]),
            Some(mode) => {
                Self::check_mode_type(mode)?;
                Ok(vec![DataType::Binary, DataType::Utf8])
            }
        }
    }
}

fn aggregate_summaries(sketch: &CompactTupleSketch<DoubleSummary>, mode: SummaryMode) -> f64 {
    let values = sketch.iter().map(|entry| entry.summary().value());
    // The Java `Math.min` and `Math.max` return NaN if either value is NaN.
    let select = |ordering| {
        move |a: f64, b: f64| match a.is_nan() || b.is_nan() {
            true => f64::NAN,
            false if b.total_cmp(&a) == ordering => b,
            false => a,
        }
    };
    match mode {
        SummaryMode::Sum => values.fold(0.0, |sum, value| sum + value),
        SummaryMode::Min => values.reduce(select(Ordering::Less)).unwrap_or(0.0),
        SummaryMode::Max => values.reduce(select(Ordering::Greater)).unwrap_or(0.0),
        SummaryMode::AlwaysOne => sketch.num_retained() as f64,
    }
}

#[cfg(test)]
mod tests {
    use datafusion_expr::ScalarUDF;

    use super::*;

    #[test]
    fn test_return_field_without_arguments() {
        for (function, expected) in [
            (
                ScalarUDF::from(TupleSketchEstimateDouble::new()),
                "requires 1 argument, got 0",
            ),
            (
                ScalarUDF::from(TupleSketchThetaDouble::new()),
                "requires 1 argument, got 0",
            ),
            (
                ScalarUDF::from(TupleSketchSummaryDouble::new()),
                "requires 1 to 2 arguments, got 0",
            ),
        ] {
            let result = function.return_field_from_args(ReturnFieldArgs {
                arg_fields: &[],
                scalar_arguments: &[],
            });
            assert!(
                matches!(&result, Err(e) if e.to_string().contains(expected)),
                "{}: {result:?}",
                function.name()
            );
        }
    }
}
