// SPDX-License-Identifier: Apache-2.0

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, Float32Array, GenericListArray, ListArray, OffsetSizeTrait,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::cast::{
    as_float32_array, as_int64_array, as_large_list_array, as_list_array,
};
use datafusion_common::{Result, ScalarValue, exec_err, internal_err, not_impl_err, plan_err};
use datafusion_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion_expr::utils::format_state_name;
use datafusion_expr::{AggregateUDFImpl, Signature, Volatility};
use datafusion_expr_common::accumulator::Accumulator;

use crate::aggregate::utils::vector::normalize;
use crate::scalar::vector::utils::is_float_vector;

fn float_vector_field() -> FieldRef {
    Arc::new(Field::new_list_field(DataType::Float32, false))
}

/// The `ARRAY<FLOAT>` type with non-nullable elements that Spark returns.
fn float_vector_type() -> DataType {
    DataType::List(float_vector_field())
}

fn float_vector_scalar(vector: Option<&[f32]>) -> Result<ScalarValue> {
    let array = match vector {
        None => ListArray::new_null(float_vector_field(), 1),
        Some(vector) => ListArray::try_new(
            float_vector_field(),
            OffsetBuffer::from_lengths([vector.len()]),
            Arc::new(Float32Array::from(vector.to_vec())),
            None,
        )?,
    };
    Ok(ScalarValue::List(Arc::new(array)))
}

fn check_dimension(expected: usize, actual: usize) -> Result<()> {
    if expected == actual {
        Ok(())
    } else {
        exec_err!(
            "vector_avg requires vectors with matching dimensions, got {expected} and {actual}"
        )
    }
}

fn for_each_valid_vector(
    values: &[ArrayRef],
    mut f: impl FnMut(&[f32]) -> Result<()>,
) -> Result<()> {
    let [vectors] = values else {
        return exec_err!("vector_avg expects one argument, got {}", values.len());
    };
    match vectors.data_type() {
        DataType::List(_) => for_each_valid_list_vector(as_list_array(vectors)?, &mut f),
        DataType::LargeList(_) => for_each_valid_list_vector(as_large_list_array(vectors)?, &mut f),
        data_type => {
            exec_err!("vector_avg expects an ARRAY<FLOAT> argument, got {data_type:?}")
        }
    }
}

fn for_each_valid_list_vector<O: OffsetSizeTrait>(
    vectors: &GenericListArray<O>,
    f: &mut impl FnMut(&[f32]) -> Result<()>,
) -> Result<()> {
    for vector in vectors.iter().flatten() {
        let vector = as_float32_array(&vector)?;
        // Spark skips the whole vector when any element is null.
        if vector.null_count() > 0 {
            continue;
        }
        f(vector.values())?;
    }
    Ok(())
}

/// Accumulator for `vector_avg`.
///
/// Spark keeps a single-precision running mean rather than a sum and a count,
/// so the same formulas are reproduced here to match its rounding behavior.
/// The state is `(avg: ARRAY<FLOAT>, count: BIGINT)`, where a null vector and
/// a zero count represent an empty partial result.
#[derive(Debug, Default)]
struct VectorAvgAccumulator {
    avg: Option<Vec<f32>>,
    count: i64,
}

impl VectorAvgAccumulator {
    fn update_vector(&mut self, input: &[f32]) -> Result<()> {
        let Some(avg) = &mut self.avg else {
            self.avg = Some(input.to_vec());
            self.count = 1;
            return Ok(());
        };
        check_dimension(avg.len(), input.len())?;
        self.count += 1;
        // Spark computes `1.0f / newCount` once, in single precision.
        let inv_count = 1.0 / self.count as f32;
        for (avg, value) in avg.iter_mut().zip(input) {
            *avg += (*value - *avg) * inv_count;
        }
        Ok(())
    }

    fn merge_vector(&mut self, other: &[f32], other_count: i64) -> Result<()> {
        let Some(avg) = &mut self.avg else {
            self.avg = Some(other.to_vec());
            self.count = other_count;
            return Ok(());
        };
        check_dimension(avg.len(), other.len())?;
        let total = (self.count + other_count) as f32;
        let left_weight = self.count as f32 / total;
        let right_weight = other_count as f32 / total;
        for (avg, value) in avg.iter_mut().zip(other) {
            *avg = *avg * left_weight + *value * right_weight;
        }
        self.count += other_count;
        Ok(())
    }
}

impl Accumulator for VectorAvgAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for_each_valid_vector(values, |vector| self.update_vector(vector))
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        float_vector_scalar(self.avg.as_deref())
    }

    fn size(&self) -> usize {
        let avg = self.avg.as_ref().map_or(0, Vec::capacity);
        std::mem::size_of_val(self) + avg * std::mem::size_of::<f32>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?, ScalarValue::Int64(Some(self.count))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let [vectors, counts] = states else {
            return exec_err!("vector_avg expects two state columns, got {}", states.len());
        };
        let vectors = as_list_array(vectors)?;
        let counts = as_int64_array(counts)?;
        for (vector, count) in vectors.iter().zip(counts) {
            if let (Some(vector), Some(count)) = (vector, count)
                && count > 0
            {
                self.merge_vector(as_float32_array(&vector)?.values(), count)?;
            }
        }
        Ok(())
    }
}

fn float_vectors_field() -> FieldRef {
    Arc::new(Field::new_list_field(float_vector_type(), false))
}

/// Accumulator for `vector_avg(DISTINCT ...)`.
///
/// Each distinct vector enters the running mean once, when it is first seen.
/// The state is the list of distinct vectors, as the bits of their elements.
#[derive(Debug, Default)]
struct VectorAvgDistinctAccumulator {
    seen: HashSet<Vec<u32>>,
    avg: VectorAvgAccumulator,
}

impl VectorAvgDistinctAccumulator {
    fn insert(&mut self, vector: &[f32]) -> Result<()> {
        let vector = vector.iter().copied().map(normalize).collect::<Vec<_>>();
        if self
            .seen
            .insert(vector.iter().map(|x| x.to_bits()).collect())
        {
            self.avg.update_vector(&vector)?;
        }
        Ok(())
    }
}

impl Accumulator for VectorAvgDistinctAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for_each_valid_vector(values, |vector| self.insert(vector))
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.avg.evaluate()
    }

    fn size(&self) -> usize {
        let elements = self.seen.iter().map(Vec::capacity).sum::<usize>();
        std::mem::size_of::<HashSet<Vec<u32>>>()
            + self.seen.capacity() * std::mem::size_of::<Vec<u32>>()
            + elements * std::mem::size_of::<u32>()
            + self.avg.size()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        // Sorted, so that the running mean of the merged states does not
        // depend on the hash order of the set.
        let mut vectors = self.seen.iter().collect::<Vec<_>>();
        vectors.sort_unstable();
        let elements = Float32Array::from_iter_values(
            vectors
                .iter()
                .flat_map(|vector| vector.iter().copied().map(f32::from_bits)),
        );
        let vectors = ListArray::try_new(
            float_vector_field(),
            OffsetBuffer::from_lengths(vectors.iter().map(|vector| vector.len())),
            Arc::new(elements),
            None,
        )?;
        let state = ListArray::try_new(
            float_vectors_field(),
            OffsetBuffer::from_lengths([vectors.len()]),
            Arc::new(vectors),
            None,
        )?;
        Ok(vec![ScalarValue::List(Arc::new(state))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let [states] = states else {
            return exec_err!(
                "vector_avg expects one distinct state column, got {}",
                states.len()
            );
        };
        for vectors in as_list_array(states)?.iter().flatten() {
            for vector in as_list_array(&vectors)?.iter().flatten() {
                self.insert(as_float32_array(&vector)?.values())?;
            }
        }
        Ok(())
    }
}

/// Accumulator for `vector_avg` over window frames whose start moves.
///
/// Spark evaluates such frames by aggregating every row in the frame again,
/// and removing a vector from a single-precision running mean would not round
/// the same way. So the vectors of the frame are kept, and the running mean
/// is computed over them in order on each evaluation.
#[derive(Debug, Default)]
struct VectorAvgSlidingAccumulator {
    frame: VecDeque<Vec<f32>>,
}

impl VectorAvgSlidingAccumulator {
    fn frame_accumulator(&self) -> Result<VectorAvgAccumulator> {
        // Dimensions are checked here rather than on update, since DataFusion adds
        // the rows entering the frame before it retracts the rows leaving it.
        let mut accumulator = VectorAvgAccumulator::default();
        for vector in &self.frame {
            accumulator.update_vector(vector)?;
        }
        Ok(accumulator)
    }
}

impl Accumulator for VectorAvgSlidingAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for_each_valid_vector(values, |vector| {
            self.frame.push_back(vector.to_vec());
            Ok(())
        })
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        // DataFusion retracts the oldest rows of the frame in the order they were
        // added, so the retracted vectors are the ones at the front of the frame.
        for_each_valid_vector(values, |_| match self.frame.pop_front() {
            Some(_) => Ok(()),
            None => internal_err!("vector_avg cannot retract a vector from an empty frame"),
        })
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.frame_accumulator()?.evaluate()
    }

    fn size(&self) -> usize {
        let vectors = self.frame.iter().map(Vec::capacity).sum::<usize>();
        std::mem::size_of_val(self)
            + self.frame.capacity() * std::mem::size_of::<Vec<f32>>()
            + vectors * std::mem::size_of::<f32>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.frame_accumulator()?.state()
    }

    fn merge_batch(&mut self, _states: &[ArrayRef]) -> Result<()> {
        internal_err!("vector_avg sliding accumulator does not merge partial states")
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
pub struct VectorAvg {
    signature: Signature,
}

impl Default for VectorAvg {
    fn default() -> Self {
        Self::new()
    }
}

impl VectorAvg {
    pub fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for VectorAvg {
    fn name(&self) -> &str {
        "vector_avg"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        internal_err!("`return_type` should not be called; `return_field` is used instead")
    }

    fn return_field(&self, arg_fields: &[FieldRef]) -> Result<FieldRef> {
        // Spark 4.2 only accepts `ARRAY<FLOAT>` and does not implicitly cast
        // other element types, so wider element types are rejected here as well.
        match arg_fields {
            [vector] if is_float_vector(vector.data_type()) => {
                Ok(Arc::new(Field::new(self.name(), float_vector_type(), true)))
            }
            _ => {
                let arg_types: Vec<&DataType> = arg_fields.iter().map(|f| f.data_type()).collect();
                plan_err!("vector_avg expects an ARRAY<FLOAT> argument, got {arg_types:?}")
            }
        }
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if acc_args.is_distinct {
            Ok(Box::new(VectorAvgDistinctAccumulator::default()))
        } else {
            Ok(Box::new(VectorAvgAccumulator::default()))
        }
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if args.is_distinct {
            return not_impl_err!("vector_avg(DISTINCT ...) over a sliding window frame");
        }
        Ok(Box::new(VectorAvgSlidingAccumulator::default()))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        if args.is_distinct {
            return Ok(vec![
                Field::new(
                    format_state_name(args.name, "distinct"),
                    DataType::List(float_vectors_field()),
                    true,
                )
                .into(),
            ]);
        }
        Ok(vec![
            Field::new(
                format_state_name(args.name, "avg"),
                float_vector_type(),
                true,
            )
            .into(),
            Field::new(
                format_state_name(args.name, "count"),
                DataType::Int64,
                false,
            )
            .into(),
        ])
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Int64Array, LargeListArray};
    use datafusion::arrow::datatypes::Float32Type;

    use super::*;

    fn vectors(rows: Vec<Option<Vec<Option<f32>>>>) -> ArrayRef {
        Arc::new(ListArray::from_iter_primitive::<Float32Type, _, _>(rows))
    }

    fn result_vector(scalar: &ScalarValue) -> Result<Option<Vec<f32>>> {
        let ScalarValue::List(list) = scalar else {
            return exec_err!("expected a list scalar, got {scalar:?}");
        };
        if list.is_null(0) {
            return Ok(None);
        }
        Ok(Some(as_float32_array(&list.value(0))?.values().to_vec()))
    }

    #[test]
    fn averages_vectors_element_wise() -> Result<()> {
        let mut acc = VectorAvgAccumulator::default();
        acc.update_batch(&[vectors(vec![
            Some(vec![Some(1.0), Some(2.0)]),
            Some(vec![Some(3.0), Some(4.0)]),
        ])])?;
        assert_eq!(result_vector(&acc.evaluate()?)?, Some(vec![2.0, 3.0]));
        Ok(())
    }

    #[test]
    fn skips_null_vectors_and_vectors_with_null_elements() -> Result<()> {
        let mut acc = VectorAvgAccumulator::default();
        acc.update_batch(&[vectors(vec![
            None,
            Some(vec![Some(1.0), None]),
            Some(vec![Some(2.0), Some(4.0)]),
            None,
        ])])?;
        assert_eq!(result_vector(&acc.evaluate()?)?, Some(vec![2.0, 4.0]));
        Ok(())
    }

    #[test]
    fn empty_group_returns_null() -> Result<()> {
        let mut acc = VectorAvgAccumulator::default();
        acc.update_batch(&[vectors(vec![None, Some(vec![Some(1.0), None])])])?;
        let result = acc.evaluate()?;
        assert_eq!(result.data_type(), float_vector_type());
        assert_eq!(result_vector(&result)?, None);
        Ok(())
    }

    #[test]
    fn empty_vectors_average_to_an_empty_vector() -> Result<()> {
        let mut acc = VectorAvgAccumulator::default();
        acc.update_batch(&[vectors(vec![Some(vec![]), Some(vec![])])])?;
        assert_eq!(result_vector(&acc.evaluate()?)?, Some(vec![]));
        Ok(())
    }

    #[test]
    fn rejects_dimension_mismatch() {
        let mut acc = VectorAvgAccumulator::default();
        let result = acc.update_batch(&[vectors(vec![
            Some(vec![Some(1.0), Some(2.0)]),
            Some(vec![Some(3.0)]),
        ])]);
        assert!(matches!(
            result,
            Err(error) if error.to_string().contains("matching dimensions, got 2 and 1")
        ));
    }

    #[test]
    fn matches_spark_running_mean_rounding() -> Result<()> {
        // The same input as the `vector_avg.feature` precision scenario. Spark's
        // incremental float mean gives 5.0500016 here, while sum / count gives 5.05.
        let rows = (1..=100)
            .map(|i| Some(vec![Some(i as f32 * 0.1)]))
            .collect();
        let mut acc = VectorAvgAccumulator::default();
        acc.update_batch(&[vectors(rows)])?;
        assert_eq!(result_vector(&acc.evaluate()?)?, Some(vec![5.050_001_6]));
        Ok(())
    }

    #[test]
    fn supports_large_list_input() -> Result<()> {
        let rows = vec![
            Some(vec![Some(1.0), Some(2.0)]),
            Some(vec![Some(3.0), Some(6.0)]),
        ];
        let large = Arc::new(LargeListArray::from_iter_primitive::<Float32Type, _, _>(
            rows,
        )) as ArrayRef;
        let mut acc = VectorAvgAccumulator::default();
        acc.update_batch(&[large])?;
        assert_eq!(result_vector(&acc.evaluate()?)?, Some(vec![2.0, 4.0]));
        Ok(())
    }

    #[test]
    fn merges_partial_states_with_count_weights() -> Result<()> {
        let mut left = VectorAvgAccumulator::default();
        left.update_batch(&[vectors(vec![
            Some(vec![Some(1.0), Some(2.0)]),
            Some(vec![Some(3.0), Some(4.0)]),
            Some(vec![Some(5.0), Some(6.0)]),
        ])])?;
        let mut right = VectorAvgAccumulator::default();
        right.update_batch(&[vectors(vec![Some(vec![Some(7.0), Some(8.0)])])])?;
        let mut empty = VectorAvgAccumulator::default();

        let states = [left.state()?, right.state()?, empty.state()?];
        let columns = (0..2)
            .map(|i| ScalarValue::iter_to_array(states.iter().map(|state| state[i].clone())))
            .collect::<Result<Vec<_>>>()?;

        let mut merged = VectorAvgAccumulator::default();
        merged.merge_batch(&columns)?;
        assert_eq!(merged.count, 4);
        assert_eq!(result_vector(&merged.evaluate()?)?, Some(vec![4.0, 5.0]));
        Ok(())
    }

    #[test]
    fn merge_rejects_dimension_mismatch() -> Result<()> {
        let mut acc = VectorAvgAccumulator::default();
        acc.update_batch(&[vectors(vec![Some(vec![Some(1.0), Some(2.0)])])])?;
        let other_vector = vectors(vec![Some(vec![Some(1.0)])]);
        let other_count = Arc::new(Int64Array::from(vec![1])) as ArrayRef;
        let result = acc.merge_batch(&[other_vector, other_count]);
        assert!(matches!(
            result,
            Err(error) if error.to_string().contains("matching dimensions, got 2 and 1")
        ));
        Ok(())
    }

    #[test]
    fn distinct_merges_partial_states_without_duplicates() -> Result<()> {
        let mut left = VectorAvgDistinctAccumulator::default();
        left.update_batch(&[vectors(vec![
            Some(vec![Some(1.0), Some(-0.0)]),
            Some(vec![Some(1.0), Some(0.0)]),
        ])])?;
        let mut right = VectorAvgDistinctAccumulator::default();
        right.update_batch(&[vectors(vec![
            Some(vec![Some(1.0), Some(0.0)]),
            Some(vec![Some(4.0), Some(8.0)]),
        ])])?;
        let mut empty = VectorAvgDistinctAccumulator::default();

        let states = [left.state()?, right.state()?, empty.state()?];
        let column = ScalarValue::iter_to_array(states.iter().map(|state| state[0].clone()))?;

        let mut merged = VectorAvgDistinctAccumulator::default();
        merged.merge_batch(&[column])?;
        assert_eq!(result_vector(&merged.evaluate()?)?, Some(vec![2.5, 4.0]));
        Ok(())
    }

    #[test]
    fn sliding_frame_averages_the_vectors_in_the_frame() -> Result<()> {
        let mut acc = VectorAvgSlidingAccumulator::default();
        assert!(acc.supports_retract_batch());
        acc.update_batch(&[vectors(vec![
            Some(vec![Some(1.0), Some(2.0)]),
            Some(vec![Some(3.0), Some(4.0)]),
        ])])?;
        assert_eq!(result_vector(&acc.evaluate()?)?, Some(vec![2.0, 3.0]));
        acc.update_batch(&[vectors(vec![Some(vec![Some(5.0), Some(6.0)])])])?;
        acc.retract_batch(&[vectors(vec![Some(vec![Some(1.0), Some(2.0)])])])?;
        assert_eq!(result_vector(&acc.evaluate()?)?, Some(vec![4.0, 5.0]));
        Ok(())
    }

    #[test]
    fn sliding_frame_retracts_the_vectors_it_skipped_on_update() -> Result<()> {
        let skipped = || {
            vectors(vec![
                None,
                Some(vec![Some(1.0), None]),
                Some(vec![Some(2.0), Some(4.0)]),
            ])
        };
        let mut acc = VectorAvgSlidingAccumulator::default();
        acc.update_batch(&[skipped()])?;
        acc.update_batch(&[vectors(vec![Some(vec![Some(6.0), Some(8.0)])])])?;
        acc.retract_batch(&[skipped()])?;
        assert_eq!(result_vector(&acc.evaluate()?)?, Some(vec![6.0, 8.0]));
        acc.retract_batch(&[vectors(vec![Some(vec![Some(6.0), Some(8.0)])])])?;
        assert_eq!(result_vector(&acc.evaluate()?)?, None);
        Ok(())
    }

    #[test]
    fn sliding_frame_rejects_dimension_mismatch_within_a_frame_only() -> Result<()> {
        let mut acc = VectorAvgSlidingAccumulator::default();
        acc.update_batch(&[vectors(vec![Some(vec![Some(1.0), Some(2.0)])])])?;
        acc.update_batch(&[vectors(vec![Some(vec![Some(3.0)])])])?;
        assert!(matches!(
            acc.evaluate(),
            Err(error) if error.to_string().contains("matching dimensions, got 2 and 1")
        ));
        acc.retract_batch(&[vectors(vec![Some(vec![Some(1.0), Some(2.0)])])])?;
        assert_eq!(result_vector(&acc.evaluate()?)?, Some(vec![3.0]));
        Ok(())
    }

    #[test]
    fn sliding_frame_matches_a_fresh_running_mean() -> Result<()> {
        // A frame of 100 rows slides over 1..=200, and the result must round the
        // same way as a running mean started over the last 100 rows.
        let row = |i: usize| vectors(vec![Some(vec![Some(i as f32 * 0.1)])]);
        let mut sliding = VectorAvgSlidingAccumulator::default();
        for i in 1..=200 {
            sliding.update_batch(&[row(i)])?;
            if i > 100 {
                sliding.retract_batch(&[row(i - 100)])?;
            }
        }
        let mut fresh = VectorAvgAccumulator::default();
        for i in 101..=200 {
            fresh.update_batch(&[row(i)])?;
        }
        assert_eq!(sliding.evaluate()?, fresh.evaluate()?);
        // The same input as the `vector_avg.feature` sliding precision scenario,
        // where sum / count would give 15.05.
        assert_eq!(result_vector(&sliding.evaluate()?)?, Some(vec![15.050_018]));
        Ok(())
    }

    #[test]
    fn rejects_non_float_vectors() {
        let udaf = VectorAvg::new();
        let list =
            |element: DataType| DataType::List(Arc::new(Field::new_list_field(element, true)));
        let field = |dt: DataType| Arc::new(Field::new("v", dt, true));
        assert!(udaf.return_field(&[field(DataType::Float32)]).is_err());
        assert!(
            udaf.return_field(&[field(list(DataType::Float64))])
                .is_err()
        );
        assert_eq!(
            udaf.return_field(&[field(list(DataType::Float32))])
                .ok()
                .map(|f| f.data_type().clone()),
            Some(float_vector_type())
        );
    }
}
