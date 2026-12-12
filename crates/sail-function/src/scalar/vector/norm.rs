// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Float32Array, GenericListArray, OffsetSizeTrait, as_large_list_array,
    as_list_array,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float32Type};
use datafusion_common::{Result, exec_err, internal_err, plan_err};
use datafusion_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDFImpl, Signature, TypeSignature,
    Volatility,
};

use super::utils::is_float_vector;
use crate::scalar::utils::make_scalar_function;

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct VectorNorm {
    signature: Signature,
}

impl Default for VectorNorm {
    fn default() -> Self {
        Self::new()
    }
}

impl VectorNorm {
    pub fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![TypeSignature::Any(1), TypeSignature::Any(2)],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for VectorNorm {
    fn name(&self) -> &str {
        "vector_norm"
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
        let valid = match args.arg_fields {
            [vector] => is_float_vector(vector.data_type()),
            [vector, degree] => {
                is_float_vector(vector.data_type()) && degree.data_type() == &DataType::Float32
            }
            _ => false,
        };
        if !valid {
            let arg_types: Vec<&DataType> = args.arg_fields.iter().map(|f| f.data_type()).collect();
            return plan_err!(
                "vector_norm expects an ARRAY<FLOAT> argument and an optional FLOAT degree, got {arg_types:?}"
            );
        }
        Ok(Arc::new(Field::new(self.name(), DataType::Float32, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        make_scalar_function(vector_norm_inner)(&args.args)
    }
}

fn vector_norm_inner(args: &[ArrayRef]) -> Result<ArrayRef> {
    if !(1..=2).contains(&args.len()) {
        return exec_err!("vector_norm needs one or two arguments");
    }
    match args[0].data_type() {
        DataType::List(_) => compute_norm(as_list_array(&args[0]), args.get(1)),
        DataType::LargeList(_) => compute_norm(as_large_list_array(&args[0]), args.get(1)),
        data_type => exec_err!("vector_norm expects an ARRAY<FLOAT> argument, got {data_type:?}"),
    }
}

fn vector_l1_norm_spark(vector: &[f32]) -> f32 {
    let mut sum = 0.0f32;
    let mut index = 0;
    let simd_limit = (vector.len() / 8) * 8;

    while index < simd_limit {
        sum += vector[index].abs()
            + vector[index + 1].abs()
            + vector[index + 2].abs()
            + vector[index + 3].abs()
            + vector[index + 4].abs()
            + vector[index + 5].abs()
            + vector[index + 6].abs()
            + vector[index + 7].abs();
        index += 8;
    }

    while index < vector.len() {
        sum += vector[index].abs();
        index += 1;
    }

    sum
}

fn vector_l2_norm_spark(vector: &[f32]) -> f32 {
    let mut sum_squared = 0.0f32;
    let mut index = 0;
    let simd_limit = (vector.len() / 8) * 8;

    while index < simd_limit {
        sum_squared += vector[index] * vector[index]
            + vector[index + 1] * vector[index + 1]
            + vector[index + 2] * vector[index + 2]
            + vector[index + 3] * vector[index + 3]
            + vector[index + 4] * vector[index + 4]
            + vector[index + 5] * vector[index + 5]
            + vector[index + 6] * vector[index + 6]
            + vector[index + 7] * vector[index + 7];
        index += 8;
    }

    while index < vector.len() {
        sum_squared += vector[index] * vector[index];
        index += 1;
    }

    (sum_squared as f64).sqrt() as f32
}

fn vector_infinity_norm_spark(vector: &[f32]) -> f32 {
    let mut maximum = 0.0f32;
    for value in vector {
        let absolute = value.abs();
        if absolute > maximum {
            maximum = absolute;
        }
    }
    maximum
}

/// A missing slice represents a vector containing null elements, not an outer NULL.
/// Spark validates the degree before checking elements for nulls.
pub(super) fn vector_norm_spark(
    vector: Option<&[f32]>,
    degree: f32,
    function: &str,
) -> Result<Option<f32>> {
    let compute = if degree == 1.0 {
        vector_l1_norm_spark
    } else if degree == 2.0 {
        vector_l2_norm_spark
    } else if degree == f32::INFINITY {
        vector_infinity_norm_spark
    } else {
        return exec_err!("{function} degree must be 1.0, 2.0, or float('inf'), got {degree}");
    };
    Ok(vector.map(compute))
}

fn compute_norm<O: OffsetSizeTrait>(
    vectors: &GenericListArray<O>,
    degrees: Option<&ArrayRef>,
) -> Result<ArrayRef> {
    let degrees = degrees.map(|array| array.as_primitive::<Float32Type>());
    let values = (0..vectors.len()).map(|row| {
        if vectors.is_null(row) || degrees.is_some_and(|array| array.is_null(row)) {
            return Ok(None);
        }
        let vector = vectors.value(row);
        let vector = vector.as_primitive::<Float32Type>();
        let values = (vector.null_count() == 0).then(|| vector.values().as_ref());
        let degree = degrees.map_or(2.0, |array| array.value(row));
        vector_norm_spark(values, degree, "vector_norm")
    });
    let values = values.collect::<Result<Vec<Option<f32>>>>()?;
    Ok(Arc::new(Float32Array::from(values)))
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{LargeListArray, ListArray};

    use super::*;

    #[test]
    fn computes_supported_norms() -> Result<()> {
        let vectors = ListArray::from_iter_primitive::<Float32Type, _, _>(vec![
            Some(vec![Some(-3.0), Some(4.0)]),
            Some(vec![Some(-3.0), Some(4.0)]),
            Some(vec![Some(-3.0), Some(4.0)]),
            Some(vec![]),
            Some(vec![Some(1.0), None]),
            None,
        ]);
        let degrees = Float32Array::from(vec![
            Some(1.0),
            Some(2.0),
            Some(f32::INFINITY),
            Some(2.0),
            Some(2.0),
            Some(2.0),
        ]);

        let actual = compute_norm(&vectors, Some(&(Arc::new(degrees) as ArrayRef)))?;
        let expected =
            Float32Array::from(vec![Some(7.0), Some(5.0), Some(4.0), Some(0.0), None, None]);
        assert_eq!(actual.as_primitive::<Float32Type>(), &expected);
        Ok(())
    }

    #[test]
    fn defaults_to_l2_norm() -> Result<()> {
        let vectors = ListArray::from_iter_primitive::<Float32Type, _, _>(vec![Some(vec![
            Some(3.0),
            Some(4.0),
        ])]);

        let actual = compute_norm(&vectors, None)?;
        assert_eq!(
            actual.as_primitive::<Float32Type>(),
            &Float32Array::from(vec![Some(5.0)])
        );
        Ok(())
    }

    #[test]
    fn rejects_invalid_degree() {
        for vector in [Some([1.0].as_slice()), Some([].as_slice()), None] {
            for degree in [3.0, f32::NAN, f32::NEG_INFINITY] {
                assert!(matches!(
                    vector_norm_spark(vector, degree, "vector_norm"),
                    Err(error) if error.to_string().contains("vector_norm degree must be")
                ));
            }
        }
    }

    #[test]
    fn matches_spark_float_edge_cases() -> Result<()> {
        let norm = |v: &[f32], d| vector_norm_spark(Some(v), d, "vector_norm");
        assert_eq!(norm(&[3.0e38, 3.0e38], 1.0)?, Some(f32::INFINITY));
        assert_eq!(norm(&[3.0e19, 4.0e19], 2.0)?, Some(f32::INFINITY));
        assert_eq!(norm(&[1.0e-23, 0.0], 2.0)?, Some(0.0));
        assert_eq!(norm(&[f32::NAN, 1.0], f32::INFINITY)?, Some(1.0));
        Ok(())
    }

    #[test]
    fn supports_large_list_arrays() -> Result<()> {
        let vectors = LargeListArray::from_iter_primitive::<Float32Type, _, _>(vec![Some(vec![
            Some(3.0),
            Some(4.0),
        ])]);

        let actual = compute_norm(&vectors, None)?;
        assert_eq!(
            actual.as_primitive::<Float32Type>(),
            &Float32Array::from(vec![Some(5.0)])
        );
        Ok(())
    }
}
